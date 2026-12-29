// A server program in a directory of its own, and connections to it.

import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import IORedis from 'ioredis';

/** A port that nobody has now. */
async function freePort() {
  const listener = net.createServer().listen(0, '127.0.0.1');
  await once(listener, 'listening');
  const { port } = listener.address();
  listener.close();
  await once(listener, 'close');
  return port;
}

export class Server {
  /** `program` is Zoltraak or a Redis. */
  static async start(program) {
    const server = new Server();
    server.program = program.includes('/') ? resolve(program) : program;
    server.dir = await mkdtemp(join(tmpdir(), 'queue-'));
    server.port = await freePort();
    server.log = '';
    process.on('exit', () => server.child?.kill('SIGKILL'));
    await server.run();
    return server;
  }

  async run() {
    const words = ['--port', String(this.port), '--dir', this.dir, '--bind', '127.0.0.1'];
    // Zoltraak always has a log, and no snapshots at certain times
    if (!basename(this.program).includes('zoltraak')) words.push('--appendonly', 'yes', '--save', '');
    this.child = spawn(this.program, words, { stdio: ['ignore', 'pipe', 'pipe'] });
    for (const stream of [this.child.stdout, this.child.stderr]) {
      stream.on('data', (text) => { this.log += text; });
    }
    for (let i = 0; i < 3000; i++) {
      if (this.child.exitCode !== null) break;
      if (await this.isListening()) return;
      await sleep(10);
    }
    throw new Error(`${this.program} does not start:\n${this.log}`);
  }

  async isListening() {
    const socket = net.connect(this.port, '127.0.0.1');
    try {
      await once(socket, 'connect');
      return true;
    } catch {
      return false;
    } finally {
      socket.destroy();
    }
  }

  /** Nothing gets a chance to end well. */
  async kill() {
    const ended = once(this.child, 'exit');
    this.child.kill('SIGKILL');
    await ended;
  }

  async remove() {
    await this.kill();
    await rm(this.dir, { recursive: true });
  }

  /** It connects again by itself, as BullMQ asks for. */
  connect() {
    const client = new IORedis({
      host: '127.0.0.1',
      port: this.port,
      maxRetriesPerRequest: null,
      retryStrategy: () => 50,
    });
    client.on('error', () => {}); // BullMQ tells the ones that count
    return client;
  }
}
