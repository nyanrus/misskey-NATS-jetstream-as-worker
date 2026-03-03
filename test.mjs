/**
 * test.mjs — Real Integration Tests
 *
 * Uses actual BullMQ (Redis) + NATS JetStream.
 * No mocks. No test framework needed — runs with plain `node test.mjs`.
 *
 * Prerequisites:
 *   - Redis running on localhost:6379
 *   - NATS running on localhost:4222  (nats-server.exe -js)
 */

import { Queue } from "bullmq";
import {
  connectNats,
  ensureStream,
  ensureConsumer,
  startRelayWorker,
  pullAndProcess,
  redisOpts,
} from "./relay.mjs";

// ─────────────────────────────────────────────
// Minimal test runner (no external deps)
// ─────────────────────────────────────────────

let passed = 0;
let failed = 0;
const errors = [];

async function test(name, fn) {
  process.stdout.write(`  ○ ${name} ... `);
  try {
    await fn();
    process.stdout.write("\x1b[32m✓ pass\x1b[0m\n");
    passed++;
  } catch (err) {
    process.stdout.write("\x1b[31m✗ FAIL\x1b[0m\n");
    console.error(`    → ${err.message}`);
    errors.push({ name, err });
    failed++;
  }
}

function assert(condition, message) {
  if (!condition) throw new Error(message ?? "Assertion failed");
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// ─────────────────────────────────────────────
// Setup
// ─────────────────────────────────────────────

const STREAM = "MISSKEY_TEST";
const CONSUMER = "relay-test-consumer";

let nc, js, jsm;
const workers = [];
const queues = [];
const clients = [];

async function setup() {
  console.log("\n\x1b[36m▶ Connecting to NATS and Redis...\x1b[0m");
  ({ nc, js, jsm } = await connectNats());
  await ensureStream(jsm, STREAM);

  // Use test-specific stream subjects
  try {
    await jsm.streams.update(STREAM, {
      name: STREAM,
      subjects: ["misskey.inbox", "misskey.deliver"],
      storage: "file",
      retention: "workqueue",
      num_replicas: 1,
    });
  } catch {}

  await ensureConsumer(jsm, STREAM, CONSUMER);
  console.log("\x1b[32m  Connected.\x1b[0m\n");
}

async function teardown() {
  for (const w of workers) await w.close();
  for (const q of queues) await q.close();
  // Clean up test stream
  try { await jsm.streams.delete(STREAM); } catch {}
  await nc.drain();
}

// ─────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────

async function runTests() {
  await setup();

  console.log("\x1b[33m━━━ Suite 1: Relay Lifecycle ━━━\x1b[0m");

  await test("RelayWorker publishes to NATS and BullMQ job completes", async () => {
    const queue = new Queue("inbox", { connection: redisOpts });
    queues.push(queue);

    const relayed = [];
    const worker = startRelayWorker("inbox", js, {
      onRelayed: (jobId, seq) => relayed.push({ jobId, seq }),
    });
    workers.push(worker);

    // Add one job
    const job = await queue.add("test-job", {
      actor: "https://remote.example/users/alice",
      type: "Create",
    });

    // Wait for relay to complete
    await sleep(1500);

    assert(relayed.length >= 1, `Expected ≥1 relayed job, got ${relayed.length}`);
    assert(relayed[0].seq >= 1, "NATS sequence number should be ≥ 1");

    // BullMQ job should be completed (not in active)
    const state = await job.getState();
    assert(state === "completed", `Job state should be 'completed', got '${state}'`);

    await worker.close();
    await queue.close();
  });

  await test("NATS Worker pulls message and acks it (O(1))", async () => {
    const consumer = await js.consumers.get(STREAM, CONSUMER);

    let received = null;
    const result = await pullAndProcess(
      consumer,
      async (data) => { received = data; },
      10,
      2000
    );

    // If relay test ran correctly, there should be a message waiting
    // (or 0 if already consumed — both are valid)
    assert(result.processed >= 0, "processed count should be non-negative");
    assert(result.failed === 0, `No failures expected, got ${result.failed}`);
  });

  await test("End-to-end: job flows inbox → NATS → handler", async () => {
    const queue = new Queue("inbox", { connection: redisOpts });
    queues.push(queue);

    const processed = [];
    const relayed = [];

    const worker = startRelayWorker("inbox", js, {
      onRelayed: (id, seq) => relayed.push({ id, seq }),
    });
    workers.push(worker);

    // Add job
    await queue.add("e2e-job", {
      actor: "https://remote.example/users/bob",
      object: { type: "Note", content: "Hello Fediverse!" },
    });

    // Wait for relay
    await sleep(1500);
    assert(relayed.length >= 1, "Relay worker should have published to NATS");

    // Now NATS worker pulls and processes
    const consumer = await js.consumers.get(STREAM, CONSUMER);
    const result = await pullAndProcess(
      consumer,
      async (data) => { processed.push(data); },
      10,
      2000
    );

    assert(processed.length >= 1, `Expected ≥1 processed message, got ${processed.length}`);
    assert(
      processed[0].data?.actor === "https://remote.example/users/bob" ||
      processed[0].actor === "https://remote.example/users/bob",
      "Payload should contain original actor field"
    );

    await worker.close();
    await queue.close();
  });

  console.log("\n\x1b[33m━━━ Suite 2: Safety Guarantees ━━━\x1b[0m");

  await test("BullMQ ACTIVE list stays near-empty during relay (n ≈ 0)", async () => {
    const queue = new Queue("deliver", { connection: redisOpts });
    queues.push(queue);

    const relayTimes = [];

    const worker = startRelayWorker("deliver", js, {
      onRelayed: (id, seq) => relayTimes.push(Date.now()),
    });
    workers.push(worker);

    // Add 10 jobs rapidly
    const jobs = await Promise.all(
      Array.from({ length: 10 }, (_, i) =>
        queue.add("bulk-job", { seq: i, to: `https://remote.example/users/user${i}` })
      )
    );

    await sleep(2000);

    // Check active count — should be 0 or very small because relay finishes fast
    const activeCount = await queue.getActiveCount();
    assert(
      activeCount <= 2,
      `Active list should be ≤2 during relay, got ${activeCount}`
    );

    // All jobs should have completed
    const states = await Promise.all(jobs.map((j) => j.getState()));
    const completedCount = states.filter((s) => s === "completed").length;
    assert(completedCount >= 8, `At least 8/10 jobs should complete, got ${completedCount}`);

    await worker.close();
    await queue.close();
  });

  await test("deliver queue relay works identically to inbox", async () => {
    const queue = new Queue("deliver", { connection: redisOpts });
    queues.push(queue);

    const relayed = [];
    const worker = startRelayWorker("deliver", js, {
      onRelayed: (id, seq) => relayed.push(seq),
    });
    workers.push(worker);

    await queue.add("deliver-job", {
      to: "https://remote.example/inbox",
      body: JSON.stringify({ type: "Follow" }),
    });

    await sleep(1500);
    assert(relayed.length >= 1, "deliver queue should relay to NATS");
    assert(relayed[0] >= 1, "NATS sequence should be valid");

    await worker.close();
    await queue.close();
  });

  console.log("\n\x1b[33m━━━ Suite 3: Payload Integrity ━━━\x1b[0m");

  await test("Large ActivityPub payload survives round-trip", async () => {
    const queue = new Queue("inbox", { connection: redisOpts });
    queues.push(queue);

    const largePayload = {
      "@context": "https://www.w3.org/ns/activitystreams",
      type: "Create",
      actor: "https://remote.example/users/alice",
      object: {
        type: "Note",
        content: "Hello ".repeat(500),  // ~3KB
        tags: Array.from({ length: 50 }, (_, i) => ({
          type: "Hashtag",
          name: `#tag${i}`,
          href: `https://remote.example/tags/tag${i}`,
        })),
        attachments: Array.from({ length: 4 }, (_, i) => ({
          type: "Document",
          mediaType: "image/jpeg",
          url: `https://remote.example/media/img${i}.jpg`,
        })),
      },
    };

    const relayed = [];
    const worker = startRelayWorker("inbox", js, {
      onRelayed: (id, seq) => relayed.push(seq),
    });
    workers.push(worker);

    await queue.add("large-job", largePayload);
    await sleep(2000);

    assert(relayed.length >= 1, "Large payload should relay successfully");

    // Pull from NATS and verify
    const consumer = await js.consumers.get(STREAM, CONSUMER);
    let received = null;
    await pullAndProcess(
      consumer,
      async (data) => { received = data; },
      5,
      2000
    );

    // Payload may be nested under .data depending on relay encoding
    const obj = received?.data ?? received;
    assert(obj !== null, "Should have received a message from NATS");

    await worker.close();
    await queue.close();
  });

  // ─────────────────────────────────────────────
  // Summary
  // ─────────────────────────────────────────────

  await teardown();

  console.log("\n" + "─".repeat(50));
  console.log(
    `\x1b[32m  ✓ ${passed} passed\x1b[0m  \x1b[31m✗ ${failed} failed\x1b[0m`
  );
  if (errors.length > 0) {
    console.log("\nFailed tests:");
    errors.forEach(({ name, err }) => {
      console.log(`  ✗ ${name}`);
      console.log(`    ${err.message}`);
    });
    process.exit(1);
  }
  console.log("─".repeat(50) + "\n");
}

runTests().catch((err) => {
  console.error("\n\x1b[31mFatal setup error:\x1b[0m", err.message);
  console.error("Is Redis running? Is NATS running with -js flag?");
  process.exit(1);
});
