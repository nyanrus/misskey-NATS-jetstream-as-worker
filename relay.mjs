/**
 * relay.mjs — Core Relay implementation
 *
 * RelayWorker : BullMQ Worker that instantly hands off to NATS JetStream
 * NatsConsumer: Pulls from JetStream, runs handler, acks O(1)
 */

import { Worker, Queue } from "bullmq";
import { connect, StringCodec, JSONCodec } from "nats";

const sc = StringCodec();
const jc = JSONCodec();

// ─────────────────────────────────────────────
// Connection helpers
// ─────────────────────────────────────────────

/**
 * Connect to NATS and return { nc, js, jsm }
 *   nc  = NatsConnection
 *   js  = JetStream client (publish / consume)
 *   jsm = JetStreamManager (create streams)
 */
export async function connectNats(servers = "nats://localhost:4222") {
  const nc = await connect({ servers });
  const js = nc.jetstream();
  const jsm = await nc.jetstreamManager();
  return { nc, js, jsm };
}

/**
 * Ensure a JetStream stream exists for Misskey queues.
 * Safe to call multiple times (idempotent).
 */
export async function ensureStream(jsm, streamName = "MISSKEY") {
  try {
    await jsm.streams.add({
      name: streamName,
      subjects: ["misskey.inbox", "misskey.deliver"],
      storage: "file",          // disk-backed → durable across NATS restarts
      retention: "workqueue",   // messages deleted after ack
      num_replicas: 1,
    });
  } catch (err) {
    // Stream already exists → update is fine
    if (err.message && err.message.includes("stream name already in use")) return;
    // "already exists" variant from some NATS versions
    if (err.api_error && err.api_error.err_code === 10058) return;
    throw err;
  }
}

/**
 * Ensure a durable pull consumer exists.
 * Returns consumer info.
 */
export async function ensureConsumer(jsm, streamName, consumerName) {
  try {
    await jsm.consumers.add(streamName, {
      durable_name: consumerName,
      ack_policy: "explicit",
      max_ack_pending: 500,     // backpressure guard
      filter_subject: "misskey.>",
    });
  } catch (err) {
    if (err.api_error && err.api_error.err_code === 10148) return; // already exists
    if (err.message && err.message.includes("consumer name already in use")) return;
    throw err;
  }
}

// ─────────────────────────────────────────────
// Redis connection config
// ─────────────────────────────────────────────

export const redisOpts = {
  host: "localhost",
  port: 6379,
};

// ─────────────────────────────────────────────
// RelayWorker factory
// ─────────────────────────────────────────────

/**
 * Start a BullMQ RelayWorker on `queueName`.
 * Each job is immediately forwarded to NATS JetStream,
 * then the BullMQ job is marked COMPLETED.
 * The BullMQ ACTIVE list stays near-empty (n ≈ 0).
 *
 * @param {string} queueName  - BullMQ queue name ("inbox" | "deliver")
 * @param {object} js         - NATS JetStream client
 * @param {object} opts       - { onRelayed(jobId, natsSeq), onError(jobId, err) }
 */
export function startRelayWorker(queueName, js, opts = {}) {
  const subject = `misskey.${queueName}`;

  const worker = new Worker(
    queueName,
    async (job) => {
      // Encode job data for NATS
      const payload = jc.encode({ bullId: job.id, data: job.data });

      // Publish to JetStream — if this throws, BullMQ retries the job
      const ack = await js.publish(subject, payload);

      opts.onRelayed?.(job.id, ack.seq);
      // Return value stored as job result (optional)
      return { natsSeq: ack.seq };
    },
    {
      connection: redisOpts,
      concurrency: 50,   // many relay workers in parallel — they finish instantly
    }
  );

  worker.on("failed", (job, err) => {
    opts.onError?.(job?.id, err);
  });

  return worker;
}

// ─────────────────────────────────────────────
// NatsConsumer helper
// ─────────────────────────────────────────────

/**
 * Pull `batchSize` messages from JetStream and process them.
 * Acks each message with O(1) NATS operation.
 *
 * @param {object} consumer   - NATS PullConsumer
 * @param {Function} handler  - async (data) => void  (your business logic)
 * @param {number} batchSize  - how many to pull at once (≤ MaxAckPending)
 * @param {number} timeoutMs  - how long to wait for messages
 */
export async function pullAndProcess(consumer, handler, batchSize = 10, timeoutMs = 2000) {
  const results = { processed: 0, failed: 0, messages: [] };

  const iter = await consumer.fetch({ max_messages: batchSize, expires: timeoutMs });

  for await (const msg of iter) {
    let decoded;
    try {
      decoded = jc.decode(msg.data);
    } catch {
      msg.nak();
      results.failed++;
      continue;
    }

    try {
      await handler(decoded);
      msg.ack();                // O(1) — NATS stream, not Redis LREM
      results.processed++;
      results.messages.push(decoded);
    } catch (err) {
      msg.nak();                // NATS redelivers after ackWait timeout
      results.failed++;
    }
  }

  return results;
}
