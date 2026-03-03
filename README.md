# Misskey × NATS JetStream — Real Integration Test

BullMQ's LREM is O(n) and NATS JetStream's ACK is O(1)

## Benchmark Result (Windows 11, i5-9400F 16GB SSD)

```
▶ Connecting...
  Connected.

━━━ A: Relay vs Naive BullMQ ━━━
(Naive: 5ms × concurrency=10  |  Relay: instant NATS hand-off)

  relay  n=10  ... done  ✓ relayed=10
  naive  n=10  ... done  ✓ processed=10
  relay  n=50  ... done  ✓ relayed=50
  naive  n=50  ... done  ✓ processed=50
  relay  n=100 ... done  ✓ relayed=100
  naive  n=100 ... done  ✓ processed=100
  relay  n=500 ... done  ✓ relayed=500
  naive  n=500 ... done  ✓ processed=500
  relay  n=1000 ... done  ✓ relayed=1000
  naive  n=1000 ... done  ✓ processed=1000
  relay  n=5000 ... done  ✓ relayed=5000
  naive  n=5000 ... done  ✓ processed=5000
  relay  n=10000 ... done  ✓ relayed=10000
  naive  n=10000 ... done  ✓ processed=10000
  relay  n=50000 ... done  ✓ relayed=50000
  naive  n=50000 ... done  ✓ processed=21624
  relay  n=100000 ... done  ✓ relayed=67613
  naive  n=100000 ... done  ✓ processed=24331

┌────────┬──────────────┬────────────┬─────────────────────┬───────────────┬───────┐
│ Jobs   │ Method       │ Time (ms)  │ Throughput (jobs/s) │ Active at end │ Done  │
┼────────┼──────────────┼────────────┼─────────────────────┼───────────────┼───────┼
│ 10     │ Relay        │         56 │      177.6          │ 0             │ 10    │
│ 10     │ Naive BullMQ │        112 │       89.6          │ 0             │ 10    │
│ 50     │ Relay        │         68 │      732.3          │ 0             │ 50    │
│ 50     │ Naive BullMQ │        114 │      437.0          │ 0             │ 50    │
│ 100    │ Relay        │         67 │     1482.4          │ 0             │ 100   │
│ 100    │ Naive BullMQ │        226 │      442.3          │ 0             │ 100   │
│ 500    │ Relay        │        192 │     2600.0          │ 0             │ 500   │
│ 500    │ Naive BullMQ │        913 │      547.9          │ 0             │ 500   │
│ 1000   │ Relay        │        317 │     3158.0          │ 0             │ 1000  │
│ 1000   │ Naive BullMQ │       1715 │      583.1          │ 0             │ 1000  │
│ 5000   │ Relay        │       1370 │     3650.5          │ 0             │ 5000  │
│ 5000   │ Naive BullMQ │       5951 │      840.2          │ 0             │ 5000  │
│ 10000  │ Relay        │       2448 │     4085.8          │ 0             │ 10000 │
│ 10000  │ Naive BullMQ │      11884 │      841.5          │ 0             │ 10000 │
│ 50000  │ Relay        │      12521 │     3993.3          │ 0             │ 50000 │
│ 50000  │ Naive BullMQ │      32566 │      664.0          │ 10            │ 21624 │
│ 100000 │ Relay        │      20450 │     3306.3          │ 50            │ 67613 │
│ 100000 │ Naive BullMQ │      36443 │      667.6          │ 10            │ 24331 │
└────────┴──────────────┴────────────┴─────────────────────┴───────────────┴───────┘

━━━ B: NATS Consumer throughput ━━━

  Publishing 100 messages ... done
  Consuming ... done

┌──────────┬──────────┬────────────┬────────────────────┐
│ Messages │ Consumed │ Time (ms)  │ Throughput (msg/s) │
┼──────────┼──────────┼────────────┼────────────────────┼
│ 100      │ 100      │         21 │     4866.7         │
└──────────┴──────────┴────────────┴────────────────────┘

━━━ C: BullMQ ACTIVE list — relay vs naive (50 jobs) ━━━
(Naive: 20ms × concurrency=5 → ACTIVE list fills up)

  relay  ... done  ✓ completed=50
  naive  ... done  ✓ completed=50

┌──────────────┬────────────┬────────────┬───────────┬──────────────┐
│ Method       │ Max ACTIVE │ Avg ACTIVE │ Completed │ Expected max │
┼──────────────┼────────────┼────────────┼───────────┼──────────────┼
│ Relay        │ 0          │ 0.0        │ 50        │ ≈ 0          │
│ Naive BullMQ │ 5          │ 1.3        │ 50        │ ≈ 5          │
└──────────────┴────────────┴────────────┴───────────┴──────────────┘

✓ Benchmark complete.
```

## Windows Setup (plain CMD / PowerShell, no WSL needed)

### Prerequisites — install these first

1. **Node.js 20+**  https://nodejs.org/
2. **Memurai (Redis) for Windows**  https://www.memurai.com/get-memurai
   → Download Develper Edition, install, it runs as a Windows Service automatically
3. **NATS Server**  https://github.com/nats-io/nats-server/releases  
   → Download `nats-server-*-windows-amd64.zip`, extract `nats-server.exe` anywhere

---

### Step-by-step

**Terminal 1 — Start NATS with JetStream enabled**
```cmd
nats-server.exe -js
```
You should see: `Server is ready`

**Terminal 2 — Install & run**
```cmd
cd relay-real
npm install
npm test
```

Also, you can run bench with `npm run bench`

---

### What it tests

| Test | What happens |
|---|---|
| Relay lifecycle | BullMQ job → RelayWorker → NATS JetStream → NatsWorker → ack |
| NATS-down safety | NATS offline → job stays in BullMQ, not lost |
| Throughput bench | 100 jobs, measures relay time vs naive BullMQ processing |
| Active-list size | Confirms BullMQ ACTIVE list stays near 0 during relay |

Redis is assumed running on `localhost:6379` (default after Windows install).  
NATS is assumed running on `localhost:4222` (default nats-server port).
