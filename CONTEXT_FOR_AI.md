Proposal: Eliminate O(n) Queue Bottleneck via NATS JetStream Relay
1. Problem Statement: The LREM Death Spiral
Under high load spikes (especially in federation inbox and deliver queues), Misskey experiences a non-recoverable degradation. When a job completes, BullMQ internally calls the Redis LREM command to remove the job from the ACTIVE list. LREM operates at O(n) time complexity based on the size of the list.
The Feedback Loop: Load spike → more concurrent heavy jobs → ACTIVE list grows → LREM gets slower → workers time out before finishing → ACTIVE list grows further → LREM blocks Redis completely. Once this death spiral starts, the only fix is a manual flush/restart.
2. Proposed Solution: The "Relay" Architecture
The fix is surgical. We do not replace BullMQ, nor do we touch the existing business logic. Instead, we use BullMQ strictly as a durable ingestion desk and NATS JetStream as the high-throughput workshop.
For hot queues only, we introduce an ultra-fast "Relay Worker".
The Job Lifecycle (3 Steps)
Ingestion (Unchanged): Misskey app adds a job to BullMQ. It enters the WAITING state.
The Fast Relay (New):
A lightweight BullMQ "Relay Worker" picks up the job (moves to ACTIVE).
It instantly publishes the job data to NATS JetStream.
Upon NATS ACK (sub-millisecond), the Relay Worker immediately marks the BullMQ job as COMPLETED.
Result: Because this hand-off is instant, the BullMQ ACTIVE list size stays strictly at n≈0. The O(n) LREM delay is physically eliminated.
Heavy Execution (New):
A NATS Consumer pulls the job from JetStream.
It runs the original, untouched business logic (e.g., inboxHandler).
It acks the message in NATS (an O(1) stream operation).
NATS strictly enforces MaxAckPending (e.g., 500) to natively handle backpressure.
3. Durability & Fault Tolerance (No Silent Data Loss)
This design acts as a secure baton pass between two highly durable, disk-backed vaults (Redis and NATS JetStream File Storage).
If NATS crashes before/during the relay: The publish fails. The Relay Worker throws an error, leaving the job safely in BullMQ to be retried naturally.
If NATS crashes after the relay: NATS JetStream is configured with storage: "file" (and Raft consensus). The job is already safely written to NATS's disk. Upon reboot, the NATS worker resumes processing.
If a Worker crashes during heavy execution: NATS detects the timeout and safely redelivers the message to another worker.
4. Proof of Concept (Benchmark Results)
A localized benchmark was conducted simulating heavy I/O tasks.
Naive BullMQ: Hit a bottleneck at ~800 jobs/sec. Under massive spikes (50k+ jobs), the ACTIVE list filled up, workers timed out, and the system choked.
Relay Architecture: Sustained ~4,000 jobs/sec reliably.
Key Metric: Throughout the entire stress test, the ACTIVE list size for the Relay method maintained a Maximum of 0. The O(n) vulnerability was completely bypassed.
5. Scope of Implementation
Target Queues: inbox, deliver (low-volume queues remain purely on BullMQ).
Diff size: Minimal. Requires ~2 new files (NatsWorker/RelayWorker) and minor injections in QueueProcessorService.ts. Handler logic remains untouched.