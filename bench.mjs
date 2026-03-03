/**
 * bench.mjs — Real Throughput Benchmark
 *
 * All BullMQ Workers are created inline (processor + listener in same scope),
 * which is the pattern confirmed working in debug.mjs.
 *
 * Key fix: never attach .on("completed") to a worker returned from
 * an external factory — attach it immediately after `new Worker(...)`.
 *
 * Run: node bench.mjs
 */

import { Queue, Worker } from "bullmq";
import { connect, JSONCodec } from "nats";
import { pullAndProcess } from "./relay.mjs";

const jc = JSONCodec();
const redisOpts = { host: "localhost", port: 6379 };

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

function waitReady(worker, ms = 10_000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("worker ready timeout")), ms);
    worker.once("ready", () => { clearTimeout(t); resolve(); });
  });
}

function fmt(n, d = 1) { return n.toFixed(d).padStart(10); }

function printTable(rows) {
  const w = rows[0].map((_, ci) => Math.max(...rows.map(r => String(r[ci]).length)));
  const bar = (l, m, r, f) => l + w.map(x => f.repeat(x + 2)).join(m) + r;
  console.log(bar("┌", "┬", "┐", "─"));
  rows.forEach((row, ri) => {
    console.log("│" + row.map((c, ci) => ` ${String(c).padEnd(w[ci])} `).join("│") + "│");
    if (ri === 0) console.log(bar("┼", "┼", "┼", "─"));
  });
  console.log(bar("└", "┴", "┘", "─"));
}

// ─────────────────────────────────────────────
// A-1: Relay benchmark
// ─────────────────────────────────────────────

async function benchRelay(js, jobCount) {
  const qName = `relay-${Date.now()}`;
  const queue  = new Queue(qName, { connection: redisOpts });

  // ── inline worker + listener (debug.mjs pattern) ──
  let completedCount = 0;
  const worker = new Worker(
    qName,
    async (job) => {
      const payload = jc.encode({ bullId: job.id, data: job.data });
      const ack = await js.publish("misskey.inbox", payload);
      return { natsSeq: ack.seq };
    },
    { connection: redisOpts, concurrency: 50 }
  );
  worker.on("completed", () => { completedCount++; });
  worker.on("failed", (_job, err) => { console.error("  [relay fail]", err.message); });
  // ──────────────────────────────────────────────────

  await waitReady(worker);
  await queue.drain();

  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: jobCount }, (_, i) =>
      queue.add("job", { seq: i, actor: `https://remote.example/u${i}` })
    )
  );

  const deadline = Date.now() + 15_000;
  while (completedCount < jobCount && Date.now() < deadline) await sleep(50);

  const elapsed     = performance.now() - t0;
  const activeAtEnd = await queue.getActiveCount();

  await worker.close();
  await queue.obliterate({ force: true });

  return { elapsed, relayed: completedCount, activeAtEnd,
           throughput: (completedCount / elapsed) * 1000 };
}

// ─────────────────────────────────────────────
// A-2: Naive BullMQ benchmark
// ─────────────────────────────────────────────

async function benchNaive(jobCount, delayMs = 5) {
  const qName = `naive-${Date.now()}`;
  const queue  = new Queue(qName, { connection: redisOpts });

  let completedCount = 0;
  const worker = new Worker(
    qName,
    async () => { await sleep(delayMs); },
    { connection: redisOpts, concurrency: 10 }
  );
  worker.on("completed", () => { completedCount++; });

  await waitReady(worker);
  await queue.drain();

  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: jobCount }, (_, i) => queue.add("job", { seq: i }))
  );

  const deadline = Date.now() + 30_000;
  while (completedCount < jobCount && Date.now() < deadline) await sleep(100);

  const elapsed     = performance.now() - t0;
  const activeAtEnd = await queue.getActiveCount();

  await worker.close();
  await queue.obliterate({ force: true });

  return { elapsed, processed: completedCount, activeAtEnd,
           throughput: (completedCount / elapsed) * 1000 };
}

// ─────────────────────────────────────────────
// B: NATS consumer throughput
// ─────────────────────────────────────────────

async function benchNatsConsume(js, streamName, consumerName, target) {
  const consumer = await js.consumers.get(streamName, consumerName);
  let total = 0;
  const t0 = performance.now();
  while (total < target) {
    const r = await pullAndProcess(consumer, async () => {}, Math.min(100, target - total), 1500);
    total += r.processed;
    if (r.processed === 0) break;
  }
  const elapsed = performance.now() - t0;
  return { elapsed, consumed: total, throughput: (total / elapsed) * 1000 };
}

// ─────────────────────────────────────────────
// C: ACTIVE list comparison — relay vs naive
// ─────────────────────────────────────────────

async function benchActiveList(js, useRelay, jobCount = 50) {
  const qName = `active-${Date.now()}`;
  const queue  = new Queue(qName, { connection: redisOpts });

  let completedCount = 0;
  let worker;

  if (useRelay) {
    worker = new Worker(
      qName,
      async (job) => {
        const payload = jc.encode({ bullId: job.id, data: job.data });
        const ack = await js.publish("misskey.inbox", payload);
        return { natsSeq: ack.seq };
      },
      { connection: redisOpts, concurrency: 50 }
    );
  } else {
    worker = new Worker(
      qName,
      async () => { await sleep(20); },         // slow handler → ACTIVE list grows
      { connection: redisOpts, concurrency: 5 } // tight concurrency cap
    );
  }
  worker.on("completed", () => { completedCount++; });

  await waitReady(worker);
  await queue.drain();

  await Promise.all(
    Array.from({ length: jobCount }, (_, i) => queue.add("job", { seq: i }))
  );

  // Sample ACTIVE count every 100ms while jobs are in-flight
  const snapshots = [];
  for (let i = 0; i < 12; i++) {
    await sleep(100);
    snapshots.push(await queue.getActiveCount());
  }

  // Wait for all to finish
  const deadline = Date.now() + 15_000;
  while (completedCount < jobCount && Date.now() < deadline) await sleep(100);

  const maxActive = Math.max(...snapshots);
  const avgActive = (snapshots.reduce((a, b) => a + b, 0) / snapshots.length).toFixed(1);

  await worker.close();
  await queue.obliterate({ force: true });

  return { maxActive, avgActive, completed: completedCount };
}

// ─────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────

const STREAM   = "MISSKEY_BENCH";
const CONSUMER = "bench-consumer";

async function main() {
  console.log("\n\x1b[36m▶ Connecting...\x1b[0m");
  const nc  = await connect({ servers: "nats://localhost:4222" });
  const js  = nc.jetstream();
  const jsm = await nc.jetstreamManager();

  // Ensure stream + consumer
  try {
    await jsm.streams.add({
      name: STREAM,
      subjects: ["misskey.>"],
      storage: "file",
      retention: "workqueue",
      num_replicas: 1,
    });
  } catch {}
  try {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER,
      ack_policy: "explicit",
      max_ack_pending: 500,
      filter_subject: "misskey.>",
    });
  } catch {}
  console.log("\x1b[32m  Connected.\x1b[0m\n");

  // ── A ─────────────────────────────────────────
  console.log("\x1b[33m━━━ A: Relay vs Naive BullMQ ━━━\x1b[0m");
  console.log("(Naive: 5ms × concurrency=10  |  Relay: instant NATS hand-off)\n");

  const tableA = [["Jobs", "Method", "Time (ms)", "Throughput (jobs/s)", "Active at end", "Done"]];

  for (const n of [10, 50, 100,500,1000,5000,10000,50000,100000]) {
    process.stdout.write(`  relay  n=${String(n).padEnd(3)} ... `);
    const r = await benchRelay(js, n);
    tableA.push([n, "Relay",       fmt(r.elapsed, 0), fmt(r.throughput), r.activeAtEnd, r.relayed]);
    console.log(`done  ✓ relayed=${r.relayed}`);

    process.stdout.write(`  naive  n=${String(n).padEnd(3)} ... `);
    const v = await benchNaive(n, 5);
    tableA.push([n, "Naive BullMQ", fmt(v.elapsed, 0), fmt(v.throughput), v.activeAtEnd, v.processed]);
    console.log(`done  ✓ processed=${v.processed}`);
  }

  console.log();
  printTable(tableA);

  // ── B ─────────────────────────────────────────
  console.log("\n\x1b[33m━━━ B: NATS Consumer throughput ━━━\x1b[0m\n");

  process.stdout.write("  Publishing 100 messages ... ");
  for (let i = 0; i < 100; i++) await js.publish("misskey.inbox", jc.encode({ seq: i }));
  console.log("done");

  process.stdout.write("  Consuming ... ");
  const b = await benchNatsConsume(js, STREAM, CONSUMER, 100);
  console.log("done\n");

  printTable([
    ["Messages", "Consumed", "Time (ms)", "Throughput (msg/s)"],
    [100, b.consumed, fmt(b.elapsed, 0), fmt(b.throughput)],
  ]);

  // ── C ─────────────────────────────────────────
  console.log("\n\x1b[33m━━━ C: BullMQ ACTIVE list — relay vs naive (50 jobs) ━━━\x1b[0m");
  console.log("(Naive: 20ms × concurrency=5 → ACTIVE list fills up)\n");

  process.stdout.write("  relay  ... ");
  const cr = await benchActiveList(js, true, 50);
  console.log(`done  ✓ completed=${cr.completed}`);

  process.stdout.write("  naive  ... ");
  const cn = await benchActiveList(js, false, 50);
  console.log(`done  ✓ completed=${cn.completed}\n`);

  printTable([
    ["Method",       "Max ACTIVE", "Avg ACTIVE", "Completed", "Expected max"],
    ["Relay",        cr.maxActive, cr.avgActive, cr.completed, "≈ 0"],
    ["Naive BullMQ", cn.maxActive, cn.avgActive, cn.completed, "≈ 5"],
  ]);

  // ── Cleanup ────────────────────────────────────
  try { await jsm.streams.delete(STREAM); } catch {}
  await nc.drain();
  console.log("\n\x1b[32m✓ Benchmark complete.\x1b[0m\n");
}

main().catch(err => {
  console.error("\n\x1b[31mFatal:\x1b[0m", err.message);
  process.exit(1);
});
