# Kafka-Lite: Distributed Event Streaming System

**Project #28 | Team No. 3 — Vipin Yadav**

A lightweight, fault-tolerant distributed commit-log and event streaming system built from scratch in **Go 1.23** and **Python 3**, inspired by the core internal architecture of **Apache Kafka**.

---

## 1. Deliverables Included

- **`Final_Report.pdf`**: Complete project report with architecture diagrams, design decisions, delivery/ordering guarantees, fault-injection results, and performance benchmarks.
- **`Presentation.pptx`**: 7-slide project presentation (5–10 min talk) covering problem statement, what we built, architecture, working mechanisms, results, and conclusion.
- **`README.md`**: Setup, build, CLI demo, and test execution guide.
- **Source Code**:
  - `api/proto/eventlog.proto` — gRPC and Protocol Buffer service definitions
  - `cmd/` — Entry points for `broker`, `coordinator`, and `kafka-cli`
  - `pkg/storage/` — Segmented append-only `.log` files, sparse `.index`, and Castagnoli CRC32 framing
  - `pkg/consensus/` — Lease-backed ownership service, epoch fencing, and consumer group coordinator
  - `pkg/broker/` — gRPC broker server, ISR replication loops, and High Watermark tracking
  - `pkg/client/` — Go Producer and Consumer SDKs
  - `scripts/` — Cluster orchestrator (`cluster.py`) and diagram/slide generators
  - `tests/` — Automated chaos tests (Durability, Epoch Fencing, Rebalancing) & performance benchmarks
  - `Dockerfile` & `docker-compose.yml` — Containerized 3-broker + coordinator setup

---

## 2. System Architecture

```
                       +-----------------------------------+
                       |  Ownership & Consensus Service    |
                       |  leases (2000ms) + epoch fencing  |
                       +-----------------+-----------------+
                                         |
                   +---------------------+---------------------+
                   | (leases & epochs)   |                     |
                   v                     v                     v
+------------+  +-----------------+  +-----------------+  +-----------------+  +------------------+
| Producers  |->|    Broker 1     |  |    Broker 2     |  |    Broker 3     |->|  Consumer Group  |
|FNV1a(key)%N|  | P0 Leader (Ep1) |  | P1 Leader (Ep1) |  | P2 Leader (Ep1) |  |assigned parts    |
+------------+  | P2 Follower     |  | P0 Follower     |  | P1 Follower     |  |reads <= HW       |
                +--------+--------+  +--------+--------+  +--------+--------+  +------------------+
                         |                    |                    |
                         +--- log replicate --+--- log replicate --+
```

### Core Mechanisms
- **Segmented Disk Storage**: Append-only binary `.log` files (10 MB default roll size) paired with 16-byte sparse `.index` entries (every 4 KB) for $O(\log M)$ binary search reads and `os.File.Sync()` (`fsync`) durability.
- **Key-Based Routing**: Deterministic `FNV-1a_32(key) % num_partitions` guarantees strict per-key ordering.
- **ISR & High Watermark**: Followers pull records via `SyncReplica` and acknowledge via `AckReplica`. Consumers only read up to the High Watermark (HW), preventing phantom reads across leader crashes.
- **Epoch Fencing**: Every leader promotion increments `LeaderEpoch`. Stale writes from partitioned/zombie leaders are rejected (`NOT_LEADER` / `FENCED_LEADER_EPOCH`).
- **Consumer Group Coordination**: Round-robin partition rebalancing on join, leave, or timeout, with durable committed offsets for at-least-once delivery.

---

## 3. Build Instructions

### Prerequisites
- **Go 1.23+**
- **Python 3.10+** (for cluster orchestration and automated chaos/benchmark scripts)
- *(Optional)* **Docker & Docker Compose** for containerized runs

### Build Binaries from Source
```bash
mkdir -p bin
go build -o bin/coordinator ./cmd/coordinator
go build -o bin/broker ./cmd/broker
go build -o bin/kafka-cli ./cmd/cli
```

### Run Go Unit Tests
```bash
go test -v -race ./pkg/storage/... ./pkg/consensus/...
```

### Set Up Python Test Environment
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## 4. Quickstart: Running & Testing the Cluster

### Option A: Local Multi-Process Cluster
```bash
# Start coordinator (:8000) and 3 brokers (:9091, :9092, :9093)
python3 scripts/cluster.py start

# Check process status
python3 scripts/cluster.py status

# Stop all cluster processes
python3 scripts/cluster.py stop
```

### Option B: Docker Compose
```bash
docker compose up --build -d
docker compose ps
docker compose down
```

### CLI Demo Walkthrough
```bash
# 1. Create a topic with 3 partitions and replication factor of 2
./bin/kafka-cli create-topic -topic orders -partitions 3 -rf 2

# 2. View cluster brokers, partition leaders, epochs, and ISR sets
./bin/kafka-cli metadata

# 3. Produce keyed events (all events with the same key map to the same partition)
./bin/kafka-cli produce -topic orders -key user-1 -value '{"order_id": 101, "item": "laptop"}'
./bin/kafka-cli produce -topic orders -key user-1 -value '{"order_id": 102, "item": "mouse"}'

# 4. Consume events in a consumer group
./bin/kafka-cli consume -topic orders -group analytics-group
```

---

## 5. Automated Verification & Benchmark Suite

Run all 4 end-to-end verification tests and performance benchmarks:
```bash
.venv/bin/python tests/run_all_tests.py
```

### Verification Matrix

| Test Case | Fault / Scenario Verified | Result |
| :--- | :--- | :---: |
| **Test 1: Durability & Failover** | Produced 100 numbered records, killed active leader via `SIGKILL`. New leader promoted via consensus; fetched all 100 records (offsets 0..99) with **0 lost records**. | **PASS** |
| **Test 2: Epoch Fencing** | Froze leader via `SIGSTOP`. Consensus elected replacement leader (Epoch 2). Revived old leader via `SIGCONT`. Stale Epoch 1 write rejected; Epoch 2 write succeeded. | **PASS** |
| **Test 3: Consumer Rebalance** | 2 consumers shared partitions `[0]` and `[1]`. Consumer 1 committed offset 14 and left. Partitions rebalanced to Consumer 2, resuming cleanly at offset 15. | **PASS** |
| **Test 4: Performance & Recovery** | Measured throughput across 256B, 1KB, and 4KB payloads, 1/3/6 partitions, leader failover latency, and consumer rebalance latency. | **PASS** |

### Measured Benchmark Highlights
- **Indexed Fetch Throughput**: Up to **276,422.6 rec/s (269.94 MB/s)** at 1 KB, and **661.61 MB/s** at 4 KB payloads.
- **Durable Produce Throughput (`fsync` per batch of 50)**: **759.9 – 988.5 rec/s** (up to **2.97 MB/s** at 4 KB).
- **Leader Failover Recovery Time**: **2,092.4 ms** mean (governed by the 2,000 ms lease TTL).
- **Consumer Rebalance & Offset Resume**: **0.9 ms** mean.
- **Generated Charts**: Saved to `tests/benchmark_results.png` and `tests/benchmark_summary.json`.
