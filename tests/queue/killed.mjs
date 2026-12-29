// Many workers and producers of BullMQ go on while their server is killed and started again:
//
//     node killed.mjs ../../zig-out/bin/zoltraak [JOBS] [KILLS]
//
// Every job whose `add` has returned has to be done in the end, and none may be left over. A job may
// run twice, as its worker cannot say that it is done while the server is away.

import { setTimeout as sleep } from 'node:timers/promises';
import { FlowProducer, Queue, QueueEvents, Worker } from 'bullmq';
import { Server } from './server.mjs';

const [program, jobCount = '3000', killCount = '3'] = process.argv.slice(2);
const queueName = 'work';
const timeLimitMs = 120_000;

const server = await Server.start(program);
/** What has gone wrong, and how often. Much of it is only that the server was away. */
const problems = new Map();
const note = (error) => {
  const text = String(error?.message ?? error).split('\n')[0];
  problems.set(text, (problems.get(text) ?? 0) + 1);
};

/** How often each job has run to its end. */
const done = new Map();

async function work(job) {
  await job.updateProgress(50);
  if (job.attemptsMade < (job.data.failures ?? 0)) throw new Error('one more try');
  if (job.name === 'parent') {
    const values = Object.values(await job.getChildrenValues());
    if (values.length !== 2) throw new Error(`${values.length} children have a value`);
  }
  done.set(job.id, (done.get(job.id) ?? 0) + 1);
  return job.data.number;
}

// Each has two connections: one of them waits for jobs
const workers = Array.from({ length: 20 }, () => {
  const worker = new Worker(queueName, work, {
    connection: server.connect(),
    concurrency: 4,
    drainDelay: 1,
    lockDuration: 3000,
    stalledInterval: 1500,
    maxStalledCount: 20,
  });
  worker.on('error', note);
  worker.on('failed', (job, error) => { if (error.message !== 'one more try') note(error); });
  return worker;
});

const events = new QueueEvents(queueName, { connection: server.connect() });
events.on('error', note);
const queues = Array.from({ length: 9 }, () => {
  const queue = new Queue(queueName, { connection: server.connect() });
  queue.on('error', note);
  return queue;
});
const flows = new FlowProducer({ connection: server.connect() });
flows.on('error', note);

/** The jobs that the server has taken. */
const added = new Set();

async function add(queue, number) {
  const data = { number, text: 'x'.repeat(number % 300) };
  const jobId = `job-${number}`;
  const kind = number % 10;
  if (kind === 9) {
    const child = (name) => ({ name, queueName, data, opts: { jobId: `${jobId}-${name}` } });
    const children = [child('left'), child('right')];
    await flows.add({ name: 'parent', queueName, data, opts: { jobId }, children });
    for (const id of [jobId, `${jobId}-left`, `${jobId}-right`]) added.add(id);
    return;
  }
  const kinds = {
    6: { delay: 50 + number % 400 },
    7: { priority: 1 + number % 5 },
    8: { attempts: 5, backoff: { type: 'exponential', delay: 20 } },
  };
  if (kind === 8) data.failures = 2;
  await queue.add('single', data, { jobId, ...kinds[kind] });
  added.add(jobId);
}

let next = 0;
const producers = queues.map(async (queue) => {
  while (next < Number(jobCount)) await add(queue, next++).catch(note);
});

const deadline = Date.now() + timeLimitMs;
const until = async (isTrue) => {
  while (!await isTrue()) {
    if (Date.now() > deadline) return false;
    await sleep(20);
  }
  return true;
};

const info = await server.connect().info('clients');
console.log(`${/connected_clients:(\d+)/.exec(info)[1]} connections`);
for (let i = 1; i <= Number(killCount); i++) {
  await until(() => done.size >= Number(jobCount) * i / (Number(killCount) + 1));
  await server.kill();
  await server.run();
  console.log(`killed after ${done.size} jobs`);
}
await Promise.all(producers);

let counts;
const isIdle = await until(async () => {
  counts = await queues[0].getJobCounts();
  const { completed, failed, ...others } = counts;
  return Object.values(others).every((count) => count === 0);
});
const missing = [...added].filter((id) => !done.has(id));
const isGood = isIdle && missing.length === 0 && counts.failed === 0 &&
  added.size > Number(jobCount) && counts.completed === done.size;
const twice = [...done.values()].filter((count) => count > 1).length;
console.log(`${added.size} jobs added, ${done.size} done, ${twice} of them more than once`);
if (!isGood) {
  console.log('missing:', missing.slice(0, 10), 'left:', counts);
  console.log(problems);
  console.log(server.log.split('\n').slice(-30).join('\n'));
}
await server.remove();
process.exit(isGood ? 0 : 1);
