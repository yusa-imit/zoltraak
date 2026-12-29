// Does one of each thing that BullMQ can do on two servers, and compares what it sees:
//
//     node features.mjs ../../zig-out/bin/zoltraak redis-server

import { setTimeout as sleep } from 'node:timers/promises';
import { DelayedError, FlowProducer, Queue, QueueEvents, Worker } from 'bullmq';
import { Server } from './server.mjs';

const queueName = 'q';

async function until(what, isTrue) {
  for (let i = 0; i < 1500; i++) {
    if (await isTrue()) return;
    await sleep(10);
  }
  throw new Error(`waited too long for: ${what}`);
}

const ids = (jobs) => jobs.map((job) => job.id);

/** A queue whose jobs wait, before any worker is there. */
const waitingSteps = {
  'add jobs of every kind': async ({ queue }) => {
    await queue.add('job', { v: 1 }, { jobId: 'first' });
    await queue.add('job', { v: 2 }, { jobId: 'before-it', lifo: true });
    await queue.add('job', { v: 3 }, { jobId: 'fifth', priority: 5 });
    await queue.add('job', { v: 4 }, { jobId: 'urgent', priority: 1 });
    await queue.add('job', { v: 5 }, { jobId: 'later', delay: 100_000 });
    await queue.add('job', { v: 6 }, { jobId: 'latest', delay: 200_000 });
    const bulk = [0, 1, 2, 3, 4];
    await queue.addBulk(bulk.map((i) => ({ name: 'job', data: { i }, opts: { jobId: `bulk-${i}` } })));
    return queue.getJobCounts();
  },
  'an id that is there already': async ({ queue }) => {
    await queue.add('job', { v: 9 }, { jobId: 'first' });
    return (await queue.getJob('first')).data;
  },
  'jobs in order': async ({ queue }) => [
    ids(await queue.getJobs(['wait', 'prioritized', 'delayed'], 0, 100, true)),
    ids(await queue.getJobs(['wait'], 1, 3, false)),
    await queue.getCountsPerPriority([0, 1, 2, 5]),
  ],
  'states': ({ queue }) =>
    Promise.all(['first', 'urgent', 'later', 'none'].map((id) => queue.getJobState(id))),
  'change a priority and a delay': async ({ queue }) => {
    await (await queue.getJob('fifth')).changePriority({ priority: 0 });
    await (await queue.getJob('latest')).changeDelay(50_000);
    return [await queue.getJobState('fifth'), ids(await queue.getDelayed())];
  },
  'promote a delayed job': async ({ queue }) => {
    await (await queue.getJob('later')).promote();
    return queue.getJobState('later');
  },
  'promote one that is not delayed': async ({ queue }) => (await queue.getJob('later')).promote(),
  'data, progress and logs': async ({ queue }) => {
    const job = await queue.getJob('first');
    await job.updateData({ v: 10 });
    await job.updateProgress({ at: 3 });
    await job.log('one');
    await job.log('two');
    const { data, progress } = await queue.getJob('first');
    return [data, progress, await queue.getJobLogs('first')];
  },
  'remove': async ({ queue }) => [
    await queue.remove('bulk-0'), await queue.remove('bulk-0'), await queue.getJobState('bulk-0'),
  ],
  'pause and resume': async ({ queue }) => {
    await queue.pause();
    const seen = [await queue.isPaused(), await queue.getJobCounts()];
    await queue.add('job', {}, { jobId: 'while-paused' });
    await queue.resume();
    return [...seen, await queue.isPaused()];
  },
  'leave out what is there twice': async ({ queue }) => {
    const deduplication = { id: 'same', ttl: 60_000 };
    const one = await queue.add('job', {}, { jobId: 'one', deduplication });
    const two = await queue.add('job', {}, { jobId: 'two', deduplication });
    return [one.id, two.id, await queue.getDeduplicationJobId('same')];
  },
};

/** One worker takes one job at a time, so that their order can be compared. */
const workingSteps = {
  'the order of the work': async ({ queue, worker, takeOrder }) => {
    worker.run();
    await until('all jobs', async () => {
      const counts = await queue.getJobCounts();
      return counts.waiting + counts.active + counts.prioritized === 0;
    });
    return [takeOrder(), await queue.getJobCounts(), (await queue.getJob('first')).returnvalue];
  },
  'try again until it is too often': async ({ queue, events, takeOrder }) => {
    const job = await queue.add('fail', {}, { jobId: 'fails', attempts: 3, backoff: 20 });
    const reason = await job.waitUntilFinished(events, 10_000).catch((error) => error.message);
    const { attemptsMade, failedReason } = await queue.getJob('fails');
    return [reason, attemptsMade, failedReason, await job.getState(), takeOrder()];
  },
  'try again by hand': async ({ queue, takeOrder }) => {
    const job = await queue.getJob('fails');
    await job.retry();
    await until('the retry', () => job.isFailed());
    return [(await queue.getJob('fails')).attemptsMade, takeOrder()];
  },
  'a job that delays itself': async ({ queue, events, takeOrder }) => {
    const job = await queue.add('delays-itself', {}, { jobId: 'self' });
    await job.waitUntilFinished(events, 10_000);
    return takeOrder();
  },
  'keep only the last ones': async ({ queue, takeOrder }) => {
    for (let i = 0; i < 6; i++) {
      await queue.add('job', {}, { jobId: `kept-${i}`, removeOnComplete: 2 });
    }
    const state = (i) => queue.getJobState(`kept-${i}`);
    await until('the last one', async () => await state(5) === 'completed');
    takeOrder();
    return Promise.all([0, 3, 4, 5].map(state));
  },
  'a tree of jobs': async ({ queue, flows, takeOrder }) => {
    const node = (id, children) => ({ name: 'job', queueName, data: { id }, opts: { jobId: id }, children });
    const tree = node('root', [node('leaf'), node('branch', [node('twig')])]);
    const { job } = await flows.add(tree);
    await until('the root', () => job.isCompleted());
    const flow = await flows.getFlow({ id: 'root', queueName });
    return [
      takeOrder().at(-1), await job.getChildrenValues(), await job.getDependenciesCount(),
      ids(flow.children.map((child) => child.job)).sort(),
    ];
  },
  'a child that fails': async ({ queue, flows, takeOrder }) => {
    const reasons = [];
    for (const option of ['failParentOnFailure', 'ignoreDependencyOnFailure']) {
      const child = { name: 'fail', queueName, opts: { jobId: `bad-${option}`, [option]: true } };
      const parent = { name: 'job', queueName, opts: { jobId: `with-${option}` }, children: [child] };
      const { job } = await flows.add(parent);
      await until('the parent', async () => await job.isCompleted() || await job.isFailed());
      const { failedReason } = await queue.getJob(job.id);
      reasons.push(await job.getState(), failedReason, await job.getIgnoredChildrenFailures());
    }
    takeOrder();
    return reasons;
  },
  'a job at certain times': async ({ queue, takeOrder }) => {
    await queue.upsertJobScheduler('often', { every: 100 }, { name: 'job', data: { s: 1 } });
    const taken = [];
    await until('three times', () => taken.push(...takeOrder()) >= 3);
    const { key, every, name } = (await queue.getJobSchedulers())[0];
    const seen = [key, every, name, await queue.removeJobScheduler('often')];
    await queue.upsertJobScheduler('yearly', { pattern: '0 0 1 1 *', tz: 'Asia/Seoul' });
    const { pattern, tz, next } = await queue.getJobScheduler('yearly');
    seen.push(pattern, tz, next, await queue.removeJobScheduler('yearly'));
    return [...seen, await queue.getJobSchedulersCount()];
  },
  'workers and metrics': async ({ queue }) => [
    (await queue.getWorkers()).length, (await queue.getMetrics('completed')).count >= 0,
  ],
};

/** No worker is there any more. */
const cleaningSteps = {
  'clean': async ({ queue }) => {
    await until('the last job', async () => (await queue.getJobCounts()).active === 0);
    await sleep(5);
    return (await queue.clean(0, 3, 'completed')).length;
  },
  'retry all that have failed': async ({ queue }) => {
    const failed = ids(await queue.getFailed()).sort();
    await queue.retryJobs({ count: 100, state: 'failed' });
    return [failed, ids(await queue.getWaiting()).sort(), await queue.getFailedCount()];
  },
  'drain': async ({ queue }) => {
    await queue.add('job', {}, { jobId: 'drained', delay: 99_999 });
    await queue.drain(true);
    const { waiting, delayed, prioritized } = await queue.getJobCounts();
    return [waiting, delayed, prioritized];
  },
  'only so many jobs in a time': async ({ connect }) => {
    const queue = new Queue('limited', { connection: connect() });
    for (let i = 0; i < 6; i++) await queue.add('job', { i });
    let count = 0;
    const start = Date.now();
    const worker = new Worker('limited', async () => { count++; }, {
      connection: connect(),
      concurrency: 5,
      limiter: { max: 2, duration: 200 },
    });
    await until('six jobs', () => count === 6);
    const isLimited = Date.now() - start >= 390;
    await worker.close();
    await queue.obliterate({ force: true });
    return isLimited;
  },
  'the job of a worker that is gone': async ({ connect }) => {
    const queue = new Queue('left', { connection: connect() });
    await queue.add('job', {}, { jobId: 'left' });
    const gone = new Worker('left', null, { connection: connect(), lockDuration: 200 });
    const job = await gone.getNextJob('token');
    await gone.close(true);
    const worker = new Worker('left', async () => 'done by another', {
      connection: connect(),
      lockDuration: 200,
      stalledInterval: 150,
    });
    await until('another worker', () => job.isCompleted());
    await worker.close();
    const { returnvalue, stalledCounter } = await queue.getJob('left');
    return [returnvalue, stalledCounter];
  },
  'events': async ({ heard }) => {
    await sleep(100);
    return [...heard].sort();
  },
  'obliterate': async ({ queue, client }) => {
    await queue.pause();
    await queue.obliterate({ force: true });
    return (await client.keys(`bull:${queueName}:*`)).sort();
  },
};

const eventNames = [
  'added', 'cleaned', 'completed', 'deduplicated', 'delayed', 'drained', 'duplicated', 'failed',
  'paused', 'progress', 'removed', 'resumed', 'retries-exhausted', 'waiting', 'waiting-children',
];

/** Returns what each step has seen. An error is something that can be seen too. */
async function tour(program) {
  const server = await Server.start(program);
  const connect = () => server.connect();
  const queue = new Queue(queueName, { connection: connect() });
  const events = new QueueEvents(queueName, { connection: connect() });
  await events.waitUntilReady();
  const heard = new Set();
  for (const name of eventNames) events.on(name, () => heard.add(name));

  let order = [];
  const takeOrder = () => { const taken = order; order = []; return taken; };
  const work = async (job, token) => {
    order.push(job.id);
    if (job.name === 'fail') throw new Error(`failed after ${job.attemptsMade} tries`);
    if (job.name === 'delays-itself' && !job.data.again) {
      await job.updateData({ again: true });
      await job.moveToDelayed(Date.now() + 50, token);
      throw new DelayedError();
    }
    return { got: job.data };
  };
  const options = { connection: connect(), concurrency: 1, autorun: false, metrics: { maxDataPoints: 9 } };
  const worker = new Worker(queueName, work, options);
  worker.on('error', () => {});
  const flows = new FlowProducer({ connection: connect() });
  const all = { queue, events, worker, flows, heard, takeOrder, connect, client: connect() };

  const seen = {};
  for (const steps of [waitingSteps, workingSteps, cleaningSteps]) {
    if (steps === cleaningSteps) await worker.close();
    for (const [name, step] of Object.entries(steps)) {
      seen[name] = JSON.stringify(await step(all).catch((error) => `error: ${error.message}`));
    }
  }
  return { server, seen };
}

const programs = process.argv.slice(2);
const tours = await Promise.all(programs.map(tour));
const [ours, theirs] = tours.map(({ seen }) => seen);
let differenceCount = 0;
for (const name of Object.keys(theirs)) {
  if (ours[name] === theirs[name]) continue;
  differenceCount++;
  console.log(`${name}:\n  ${programs[0]}: ${ours[name]}\n  ${programs[1]}: ${theirs[name]}`);
}
console.log(`${Object.keys(theirs).length} steps, ${differenceCount} differences`);
await Promise.all(tours.map(({ server }) => server.remove()));
process.exit(differenceCount === 0 ? 0 : 1);
