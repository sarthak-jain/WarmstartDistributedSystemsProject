# warmstart: a distributed KV-cache platform for LLM inference

**One big project, built in milestones.** Prepared for Sarthak, November 2026.

warmstart serves real LLM chats and makes them faster by storing and reusing the model's KV cache (the attention state computed from the prompt) in a **distributed storage system you build yourself**. That storage system has its own write-ahead log, checksums, LSM-tree storage engine, tiered cache, sharding, replication and Raft-based control plane. **One web UI**, fed by Server-Sent Events, shows everything as it happens: tokens streaming, cache hits, WAL appends, replication acks, failovers and repairs.

> How to use this file: save it as `docs/SPEC.md` in a new repo. Put the "CLAUDE.md" block from section 3 at the repo root. Then work through **one milestone at a time** with Claude in IntelliJ.

---

## 1. Ground rules

### 1.1 Employer safety (short version)
- Personal laptop, personal GitHub account, personal time. No internal Amazon code, docs, designs, metrics or tools.
- Build only from public sources (papers, open-source docs). Nothing about FSx, Lustre-compatibility, S3 tiering or backup orchestration. This project is about **inference serving**, a different domain from your day job.
- No money from the project (H1B). Skim the written outside-activity policy once to confirm public repos are fine.

### 1.2 Assumptions (tell me if any are wrong)
1. **5–8 hours a week.** The whole plan takes about 9–11 months. You'll have a **demo-able MVP after milestone 4 (~3.5 months)**, and every milestone ends with something you can post.
2. **Languages:** **Go** for the inference side (gateway, worker agent, load generator), because inference-routing open source such as llm-d and the Kubernetes Inference Gateway is Go. **Java 21** for the storage side (storage nodes, storage engine, Raft control plane), because it's your strongest language and that's where the deepest code lives. If you'd rather do it all in one language, the design works unchanged.
3. **Windows laptop + WSL2 (Ubuntu 24.04) + Docker Desktop.** Repo lives in the Linux file system (`~/code/warmstart`), not `/mnt/c`. Give WSL about 12 GB RAM in `.wslconfig`.
4. **Models run on CPU** via llama.cpp's `llama-server` with a small GGUF model (default: Qwen2.5-0.5B-Instruct Q4_K_M, about 400 MB; Llama-3.2-1B as an alternative). No GPU needed. Absolute speeds will be slow; **relative** improvements are the point.
5. **You write the core algorithms** (WAL, LSM, replication, Raft) with Claude as a pair. Claude writes scaffolding, UI, Docker, tests and benchmark harnesses, and every file is heavily commented (see section 3).

### 1.3 Accelerated schedule: 3 h/day, ~6 days a week, with Claude
About 18 effective hours a week. Claude speeds up scaffolding, UI, Docker, tests and benchmark harnesses roughly 2–3x. Core algorithms you write yourself and distributed-systems debugging speed up much less, around 1.2–1.5x.

| Milestone | Target finish |
|---|---|
| M0 Foundations | Dec 2, 2026 |
| M1 Streaming inference | Dec 6 |
| M2 WAL + crash recovery | Dec 13 |
| M3 LSM engine + value log | Dec 24 |
| **M4 Warm starts (MVP, first big post)** | **~Jan 4, 2027** |
| M5 Routing + backpressure | Jan 11 |
| M6 Tiered caching | Jan 18 |
| M7 Sharding | Jan 25 |
| M8 Replication + repair | Feb 8 |
| M9 Raft control plane | Feb 25 |
| M10 Chaos suite | Mar 4 |
| M11 Benchmarks + write-ups | **~Mar 11, 2027** |

Allow 2–3 weeks of slack for on-call weeks and holidays. Start applying once M4 is done.

---

## 2. The big picture

### 2.1 What the system does, in one paragraph
A user chats in the browser. The **gateway** hashes the conversation's prefix and asks the **cache directory**: "has anyone computed this prefix's KV cache?" If a worker already holds it, the request goes there (**prefix-aware routing**). If the KV cache was saved earlier, the worker's **agent** fetches the snapshot from the **KV store**, verifies its checksum and restores it into llama.cpp, so the model skips recomputing the prompt (**warm start**). Otherwise the worker computes from scratch, and afterwards the agent saves the new KV snapshot to the store. The store is a **sharded, replicated, crash-safe key-value database** you build: WAL → memtable → SSTables, large blobs in a value log, RAM → disk tiers, consistent-hash sharding, primary-backup replication, Merkle-tree anti-entropy, and a Raft-replicated control plane holding the shard map. Every component emits events, and the UI shows them live over SSE.

### 2.2 Architecture
```
                         ┌──────────────────────────────────────────────┐
  Browser  ── SSE ──────>│  Console (one web UI): chat • topology •     │
  (one UI)  <── tokens ──│  live event timeline • charts • chaos panel  │
                         └───────────────▲──────────────────────────────┘
                                         │ /api, /events (SSE fan-in)
 ┌───────────────────────────────────────┴───────────────────────────────┐
 │ GATEWAY (Go)                                                          │
 │  OpenAI-style /v1/chat/completions (streaming) • prefix hashing       │
 │  router (round-robin | least-loaded | prefix-affinity w/ bounded load)│
 │  admission control, queues, 429/503 + Retry-After • event fan-in      │
 └───────┬───────────────────────┬───────────────────────┬───────────────┘
         │                       │                       │
 ┌───────▼───────┐       ┌───────▼───────┐       ┌───────▼───────┐
 │ WORKER 1      │       │ WORKER 2      │       │ WORKER 3      │
 │ llama-server  │       │ llama-server  │       │ llama-server  │
 │ + agent (Go): │       │ + agent       │       │ + agent       │
 │ save/restore  │       │               │       │               │
 │ slots, chunk, │       │               │       │               │
 │ checksum,     │       │               │       │               │
 │ upload/fetch  │       │               │       │               │
 └───────┬───────┘       └───────┬───────┘       └───────┬───────┘
         └───────────── gRPC (smart client w/ shard map) ┘
                                 │
 ┌───────────────────────────────▼───────────────────────────────────────┐
 │ KV STORE (Java) — N storage nodes, each:                              │
 │   WAL (CRC32C, group commit) → memtable → SSTables (bloom filters,    │
 │   compaction) + value log for large blobs (WiscKey-style)             │
 │   RAM tier (S3-FIFO/LRU) → disk tier • scrubber • Merkle anti-entropy │
 │   shards via consistent hashing (vnodes) • primary-backup replication │
 ├───────────────────────────────────────────────────────────────────────┤
 │ CONTROL PLANE (Java): 3-node Raft group → membership, shard map +     │
 │ epochs, failover decisions, leases                                    │
 └───────────────────────────────────────────────────────────────────────┘
```

### 2.3 Concepts covered, and the milestone that covers each
| Area | Concepts | Milestone |
|---|---|---|
| Inference | Token streaming, prefill vs. decode, TTFT, KV cache, prompt-prefix reuse | M1, M4 |
| Storage engine | Write-ahead log, CRC32C, fsync and group commit, crash recovery, torn writes | M2 |
| Database | Memtable, SSTables, bloom filters, compaction, write amplification, key-value separation, secondary index | M3 |
| Integrity | End-to-end checksums (SHA-256 per blob, CRC per record and block), scrubbing, bit-rot repair | M2, M4, M10 |
| Caching | Content-addressed prefix chains, tiering RAM → disk, LRU vs. S3-FIFO, admission, pinning, prefetch | M4, M6 |
| Distributed routing | Consistent hashing with bounded loads, backpressure, admission control | M5 |
| Sharding | Consistent hashing with vnodes, shard map epochs, smart clients, rebalancing | M7 |
| Replication | Primary-backup log shipping, quorum acks, failover, read repair, Merkle-tree anti-entropy | M8 |
| Consensus | Raft (election, log replication, snapshots), leases, fencing tokens | M9 |
| Verification | Fault injection, deterministic simulation, invariant checking, linearizability of the control plane | M10 (and throughout) |
| Performance | TTFT p50/p99, throughput, hit rate, write amplification, recovery time | M11 (and throughout) |

---

## 3. CLAUDE.md: coding and commenting rules (put this at the repo root)

```
# warmstart — instructions for Claude

Read docs/SPEC.md first. Work on ONE milestone at a time; never start the next
milestone until I say so. For each task: propose interfaces and file layout first,
wait for my OK, then implement with tests.

## Learning mode
I am implementing this to learn and to explain it in interviews. For core
algorithms (WAL, recovery, LSM/compaction, replication, Raft, routing), give me a
commented skeleton with TODOs and the tests first; I will implement, then you
review. For scaffolding, UI, Docker, and benchmark harnesses, implement fully.

## Commenting standard (detailed, but never noise)
Every source file starts with a header block:
  - WHAT: what this component is, in 2–3 sentences.
  - WHY: what problem it solves in the system and which milestone introduced it.
  - CONCEPT: the DS/storage concept it demonstrates, with a reference
    (paper, book chapter, or well-known system) where useful.
Inside code, use tagged comments:
  // INVARIANT: a property that must always hold (and where it is checked)
  // FAILURE:   what happens if we crash/timeout/get corrupted data here
  // ORDERING:  why these steps happen in this order (e.g. fsync before ack)
  // TRADEOFF:  the alternative we did not choose and why
  // PERF:      why this is fast/slow and what we measured
  // LEARN:     a short explanation of a concept for a reader new to it
Comments explain WHY, not WHAT the next line does. Every public method has a doc
comment covering parameters, return value, errors, and thread-safety.

## Code rules
- Java 21 (records, sealed interfaces, virtual threads), Gradle. Go 1.23+.
- No new dependencies beyond docs/SPEC.md section 8 without asking.
- Every component emits structured events (section 5) — no silent state changes.
- All I/O behind interfaces so tests can inject faults (slow, fail, corrupt, crash).
- After each milestone update README.md, docs/DESIGN.md (decisions + tradeoffs),
  and docs/JOURNAL.md (what broke, what I learned).
```

---

## 4. Repo layout
```
warmstart/
  docs/ SPEC.md DESIGN.md JOURNAL.md diagrams/
  gateway/            (Go)  cmd/gateway, internal/{router,prefix,admission,events,console}
  agent/              (Go)  cmd/agent, internal/{llama,snapshot,chunk,storeclient}
  loadgen/            (Go)  cmd/loadgen, workloads/{chat,rag,agent}.yaml
  store/              (Java) Gradle multi-module:
     engine/          WAL, memtable, sstable, bloom, compaction, vlog, tiers
     node/            gRPC server, replication, scrubber, anti-entropy
     control/         Raft, shard map, membership
     client/          smart client (Java) + proto definitions shared with Go
  proto/              warmstart.proto (store + control + events)
  ui/                 Vite + TypeScript + Chart.js (built into gateway via go:embed)
  deploy/             docker-compose.yml, grafana/, prometheus.yml, models/README.md
  chaos/              scripts + scenario files
  bench/              benchmark scripts, results/*.csv, charts
```

---

## 5. Data model, APIs and events

### 5.1 Prefix chain and keys
- A conversation is a list of messages. Prefix chain: `h0 = SHA-256(model_id ‖ model_build ‖ ctx_params ‖ system_prompt)`, then `h_i = SHA-256(h_{i-1} ‖ role_i ‖ content_i)`.
- **Snapshot key** = `h_k` for the longest prefix that was saved. Content-addressed, so the same prefix always gives the same key, which gives you dedupe for free.
- **Compatibility guard:** llama.cpp slot files are only valid for the same model, build and context settings. These go into `h0` and the metadata, and a restore that doesn't match is refused.

### 5.2 Records stored in the KV store
```
SnapshotMeta  (small, in LSM)       key: "meta/" + h_k
  { key, model_id, model_build, n_tokens, size_bytes, sha256, chunk_count,
    chunk_size, created_at, last_access_at, tier, epoch, version }
SnapshotChunk (large, in value log) key: "chunk/" + h_k + "/" + i
  { bytes (≤ 4 MiB), crc32c }
Conversation  (small, in LSM)       key: "conv/" + conv_id
  { messages[], prefix_chain[], last_worker, updated_at }
Secondary index (M3)                key: "idx/model/" + model_id + "/" + h_k -> ""
```

### 5.3 Store API (gRPC, `proto/warmstart.proto`)
`Put(key, value, expected_version?) → version` · `Get(key, consistency=ONE|QUORUM|PRIMARY) → value, version` · `Delete(key)` · `Scan(prefix, limit, cursor)` · `PutStream / GetStream` (chunked blobs) · `Stat()` · admin: `Compact, Scrub, Flush`.

### 5.4 Gateway API
- `POST /v1/chat/completions` (OpenAI-compatible subset, `stream: true` → SSE tokens)
- `GET /events` (SSE, the merged event stream for the UI) · `GET /api/topology` · `POST /api/chaos/{action}` · `GET /metrics` (Prometheus)

### 5.5 Event schema (every component emits these; the console merges them)
```json
{ "ts": "2026-12-01T10:15:02.123Z", "component": "store-node-2", "kind": "wal.append",
  "trace_id": "c0ffee…", "shard": 7, "data": { "segment": 3, "offset": 1048576,
  "bytes": 4096, "crc32c": "9a3f0c21", "group_size": 12 } }
```
Example kinds: `chat.request`, `chat.token`, `route.decision`, `cache.hit|miss`, `snapshot.save|restore`, `checksum.ok|mismatch`, `wal.append|fsync|recover`, `memtable.flush`, `compaction.start|end`, `tier.promote|demote|evict`, `shard.move`, `repl.ship|ack|lag`, `failover`, `raft.elect|commit`, `scrub.repair`, `chaos.inject`.
Each request carries a **trace_id**, so the UI can show one request's whole journey: route → restore → checksum → generate → save → WAL → replicate.

---

## 6. The one UI (it grows with each milestone)
One page, four areas:
1. **Chat (left):** streamed tokens. Under each reply, a badge like *"TTFT 210 ms · warm restore from store (1,912 tokens) · worker-2"*. Click it to open the request's **trace view**: a waterfall of its events, with the time spent in each.
2. **Topology (top right):** workers, store nodes (shard ownership, primary or replica, tier fill) and the Raft group (leader star, term). Nodes pulse when they emit events.
3. **Live event timeline (bottom right):** an auto-scrolling, filterable list of events, color-coded by layer (inference, cache, storage, replication, consensus). There's a pause button for screenshots.
4. **Charts + chaos (tabs):** TTFT p50/p99, hit rate, QPS, WAL fsync latency, compaction write amplification, replication lag. Chaos buttons: kill or restart any node, partition, slow disk, corrupt a block, fill disk.

The UI is built as Vite + TypeScript with an `EventSource` client and Chart.js, and served by the gateway. Keep it plain and clean; the events are the show.

---

## 7. Milestones
Estimates assume 5–8 h/week. Each milestone lists its **goal, concepts, tasks, done-when, tests and a demo/post idea**. Don't skip the "done when" checks; they're what you'll quote in interviews.

### M0: Foundations (weeks 1–2)
- **Goal:** the repo, toolchain and an empty, working skeleton of everything.
- **Tasks:** set up WSL2, JDK 21, Go, Node and Docker. Download the GGUF model (`deploy/models/README.md` explains how). Run `docker-compose` with 3 `llama-server` workers (`--parallel 2 --slot-save-path /slots -c 4096`), a gateway "hello" and the UI shell. Define `warmstart.proto` and the event schema. Build the event bus: each service exposes `GET /events` and the gateway fans them in to the UI.
- **Done when:** the UI shows a heartbeat event from every component.
- **Concepts:** structured events, tracing IDs, SSE vs. WebSockets (write down why you chose SSE).

### M1: Streaming inference through the gateway (weeks 3–4)
- **Goal:** chat with a real LLM through your gateway, with tokens streaming to the UI.
- **Tasks:** an OpenAI-style endpoint, a round-robin router, SSE token passthrough, and cancellation when the browser disconnects (context propagation). Measure **TTFT** and tokens/s, and note how they split into prefill and decode.
- **Done when:** chat works, the badge shows TTFT, and the event timeline shows `chat.request → route.decision → chat.token…`.
- **Tests:** an SSE streaming test against a fake llama server, and a cancellation test.
- **Post:** "I'm building an inference platform from scratch. Step 1: streaming tokens through my own gateway."

### M2: Single-node storage engine, part 1: WAL and crash recovery (weeks 5–7)
- **Goal:** a durable single-node KV store in Java.
- **Tasks:**
  - WAL record format: `[len u32][crc32c u32][type u8][seq u64][key][value]`. Segmented WAL files (64 MiB).
  - **Group commit:** batch concurrent writes into one fsync. Make it configurable: `fsync=always|group|none`.
  - In-memory map as a temporary state machine. **Recovery:** scan the segments, verify CRCs, and **truncate at the first torn or corrupt record**.
  - gRPC `Put/Get/Delete`. Events: `wal.append`, `wal.fsync`, `wal.recover`.
- **Done when:** a script `kill -9`s the node 200 times mid-load, and after every restart **every acknowledged write is present and no corrupt value is returned.**
- **Tests:** unit tests for record encode/decode; fuzzing of the decoder with random bytes; a **fault-injecting file interface** (`FaultyFileChannel`) that can tear writes, drop un-fsynced data or throw IOException.
- **Bench:** puts/sec and p99 for `always` vs. `group`, with batch-size charts.
- **Concepts:** ORDERING (write → fsync → ack), torn writes, idempotent replay by sequence number.

### M3: Single-node storage engine, part 2: LSM tree and value log (weeks 8–11)
- **Goal:** turn the store into a real LSM storage engine.
- **Tasks:**
  - **Memtable** (skip list) → flush to immutable **SSTables**: sorted data blocks with a CRC32C per block, a sparse index, a **bloom filter** and a footer. A `MANIFEST` file lists live tables and is updated atomically (temp → fsync → rename → fsync the directory).
  - **Compaction:** size-tiered first, leveled as an option. Tombstones and their GC.
  - **Value log (WiscKey-style key-value separation):** values over 64 KiB (the snapshot chunks) go to an append-only vlog, and the LSM stores pointers. Add vlog GC.
  - `Scan(prefix)` with iterators merging the memtable and the SSTables, and the `idx/model/...` secondary index kept consistent in the same WAL batch.
  - UI: a "Storage engine" panel showing the memtable size, the SSTable levels as stacked boxes and compaction animations.
- **Done when:** a 20 GB randomized workload matches a reference `TreeMap` model exactly (a model-based test), including after crashes during flush and compaction.
- **Bench:** write amplification and read amplification, bloom-filter false-positive rate vs. bits per key, and the effect of key-value separation on compaction cost.
- **Post:** "I built an LSM-tree storage engine in Java. Here's what write amplification looks like."

### M4: KV-cache persistence: warm starts (weeks 12–15). ⭐ MVP
- **Goal:** the first end-to-end "wow": a restarted worker resumes a conversation warm.
- **Tasks:**
  - Gateway: compute the prefix chain, keep `Conversation` records in the store, and look up the longest saved prefix.
  - Agent: after a response, call llama.cpp `POST /slots/{id}?action=save`, then read the file, **chunk it (4 MiB), CRC each chunk and SHA-256 the whole file**, stream the chunks to the store, and write `SnapshotMeta` last. Writing meta last is the *commit point*: a snapshot without meta is invisible and gets GC'd. Before a request: if a snapshot exists and its prompt is longer than the **break-even length**, fetch it, verify the checksums, write the slot file and call `action=restore`.
  - **End-to-end integrity:** a checksum mismatch at any layer means falling back to recompute, plus a `checksum.mismatch` event. Corrupted data never goes into the model.
- **Done when:** with 3 workers on round-robin, a returning conversation on a *different* worker restores warm. Restarting a worker keeps conversations warm. A corrupted chunk is detected and the system recovers.
- **Bench:** TTFT for cold vs. warm vs. resident across prompt lengths (500 to 4,000 tokens), and the **restore vs. recompute break-even curve**.
- **Post (the big one):** a 90-second video. A long conversation; kill the worker; the next message is still fast. Show the trace waterfall.

### M5: Smarter routing and backpressure (weeks 16–18)
- **Goal:** route requests to where the cache already lives, and stay healthy under overload.
- **Tasks:** a cache directory (which worker holds which prefix in RAM); **prefix-affinity routing with consistent hashing with bounded loads**; least-loaded as a comparison; per-worker queues; a global concurrency limit; **429 vs. 503 with Retry-After**; client-side retry with jittered exponential backoff in loadgen. The UI gets a router switch.
- **Done when:** under the RAG workload, prefix-affinity beats round-robin on TTFT p50 and p99. At 3x overload, admitted p99 stays bounded and the excess gets 429s, not timeouts.
- **Bench:** TTFT and goodput per policy; goodput vs. offered load.

### M6: Tiered caching (weeks 19–21)
- **Goal:** treat the store as a cache hierarchy.
- **Tasks:** a RAM tier in front of disk on each store node; eviction policies behind an interface (**LRU, S3-FIFO**) plus TinyLFU-style admission; **pinning** for snapshots being restored; TTL and a size budget with GC; **prefetch** of the likely next-turn snapshot to the worker that will get it.
- **Done when:** a hit-rate-vs-cache-size curve for both policies on each workload; pinned items are never evicted mid-restore (tested).
- **Concepts:** working sets, scan resistance, why S3-FIFO beats LRU for one-hit wonders.

### M7: Sharding (weeks 22–24)
- **Goal:** spread the store across N nodes.
- **Tasks:** consistent hashing with **virtual nodes**; a **shard map with an epoch number** (static config file for now, Raft in M9); a **smart client** in Go and Java that routes by key and refreshes the map on `WRONG_SHARD(epoch)`; **live rebalancing** when a node is added: stream shard data, dual-read during the move, then cut over by bumping the epoch.
- **Done when:** adding a node moves about 1/N of the data, with no failed requests during the move. The UI animates shards moving.
- **Tests:** a property test that every key has exactly one owner per epoch; a concurrent rebalance under load with a model check.

### M8: Replication and repair (weeks 25–29)
- **Goal:** survive node loss without losing data.
- **Tasks:**
  - **Primary-backup per shard:** the primary ships WAL records to 2 replicas and acks after W of 3. Make the read path configurable (`PRIMARY` for read-your-writes, `ONE` for speed, `QUORUM`).
  - **Failover:** for now the controller promotes the most up-to-date replica (highest applied seq), and the shard epoch fences the old primary.
  - **Read repair** and **anti-entropy with Merkle trees** per shard range: replicas compare tree hashes and sync only the ranges that differ.
  - UI: replication lag per replica and a "failover" animation.
- **Done when:** killing a primary under load loses **zero acknowledged writes** (checked by the verifier), and a wiped replica rebuilds itself through anti-entropy.
- **Bench:** write latency for W=1, W=2 and W=3; failover time; anti-entropy bandwidth vs. a full copy.

### M9: Raft control plane (weeks 30–35). The deepest milestone
- **Goal:** replace the static shard map and failover logic with a consensus-backed control plane.
- **Tasks:** **Raft from scratch in Java** (election with randomized timeouts, log replication, persistence, snapshots, PreVote) on a 3-node group. Its state machine holds membership, the shard map plus epochs and primary assignments. Primary **leases** with **fencing tokens** (term + index), so a partitioned old primary can't accept writes. Store nodes heartbeat to the leader, and the leader drives failover.
- **Done when:** under partitions and leader crashes there's never more than one primary per shard per epoch, which the verifier checks. A **linearizability checker** (Wing & Gong / Porcupine-style) passes on control-plane operation histories, and a deliberately broken version fails it.
- **Tests:** deterministic simulation of the Raft group with seeded message loss, reordering and crashes over 10k seeds.
- **Post:** "Leader killed, shard primaries re-assigned in X ms, zero split-brain across 10,000 simulated failure schedules."

### M10: Chaos and verification suite (weeks 36–38)
- **Goal:** prove the whole system is correct under failure, end to end.
- **Tasks:** scenario files (`chaos/*.yaml`): kill, pause, partition, slow disk, disk full, bit flip in an SSTable or vlog, clock skew on lease holders. A **scrubber** that verifies checksums in the background and repairs from replicas. A **verifier** that records every acknowledged write and checks after each scenario: no acked write lost, no corrupt read served, one primary per shard per epoch, and every snapshot restored into a model passed its SHA-256.
- **Done when:** the whole suite runs in CI nightly (GitHub Actions) and produces a report page with a table of scenarios, faults and results.

### M11: Benchmarks, polish, write-ups (weeks 39–42)
- One `bench/` script per chart, results as CSV, and charts in the README. Each table lists the hardware (for example "WSL2 on a <laptop model>, CPU-only").
- README: hero GIF, architecture diagram, "Guarantees" section, "Failure modes tested" table, "Known limitations", and how to run it in one command.
- Three blog posts on your site: (1) warm starts and the break-even curve, (2) building the LSM engine, (3) Raft plus fencing and the bug the checker caught.

### Stretch (after M11, only if you want)
- MVCC with snapshot reads for `Conversation` records (multi-version keys + read timestamps)
- A run on a rented GPU for a weekend to show the same relative gains on real hardware
- Rewrite the WAL or SSTable hot path in Rust and compare
- Erasure coding for cold snapshots instead of 3x replication

---

## 8. Tech stack
- **Go:** standard library `net/http` (SSE), `google.golang.org/grpc`, `prometheus/client_golang`, `testify`, Go fuzzing.
- **Java 21:** Gradle, gRPC-Java + Protobuf, `java.util.zip.CRC32C`, `MessageDigest` (SHA-256), JUnit 5, jqwik (property tests), JMH (microbenchmarks), Micrometer → Prometheus. Write the storage engine yourself; no RocksDB, since this *is* the RocksDB-like part.
- **Inference:** llama.cpp `llama-server` (Docker image or a WSL2 build), Qwen2.5-0.5B-Instruct GGUF.
- **UI:** Vite + TypeScript + Chart.js, `EventSource`.
- **Ops:** Docker Compose, Prometheus + Grafana (dashboards committed), Toxiproxy for network faults, GitHub Actions.

---

## 9. Benchmarks you'll be able to show
| Chart | Milestone |
|---|---|
| TTFT: cold vs. warm restore vs. resident, across prompt lengths | M4 |
| Restore-vs-recompute break-even point | M4 |
| WAL throughput and p99: fsync always vs. group commit | M2 |
| LSM write amplification, bloom-filter false-positive rate | M3 |
| TTFT p50/p99 and goodput per routing policy; goodput under overload | M5 |
| Hit rate vs. cache size: LRU vs. S3-FIFO | M6 |
| Data moved when adding a node (≈1/N) | M7 |
| Write latency by W; failover time; anti-entropy bandwidth | M8 |
| Control-plane failover time; simulation seeds passed | M9 |

---

## 10. Resume bullets (fill in your real measured numbers at the end)
- Built **warmstart**, a distributed KV-cache platform for LLM inference (Go gateway and agents, Java storage), cutting time-to-first-token **[X]%** for returning conversations by persisting and restoring llama.cpp KV-cache snapshots with prefix-aware routing (consistent hashing with bounded loads).
- Implemented the storage layer from scratch: a WAL with CRC32C and group commit, an LSM tree (SSTables, bloom filters, compaction) with WiscKey-style value separation, and a RAM/disk tier with S3-FIFO eviction. Sustained **[N] writes/s**, recovered from **[200]** kill -9 crashes with **zero** lost acknowledged writes.
- Sharded the store with consistent hashing and live rebalancing, replicated it with primary-backup log shipping and Merkle-tree anti-entropy, and coordinated failover through a **Raft** control plane with leases and fencing tokens. **0** split-brain events across **[10k]** simulated failure schedules.
- Built end-to-end integrity checks (SHA-256 per snapshot, CRC per record and block, background scrubbing), so corrupted data is never loaded into a model. Validated with a chaos suite of **[K]** fault scenarios running nightly in CI.

---

## 11. LinkedIn plan
One short post per milestone (M1, M2, M3, M4, M5, M8, M9, M11), each with a video under 90s recorded from the UI. Lead with the **visible effect** ("killed the worker, the next reply was still fast"), then one sentence on the concept, then the repo link. In roughly 10 months that's about 8 posts that show steady, deep progress, which is a better signal than one big launch.

## 12. Interview talking points
- Why KV cache reuse matters (prefill cost and TTFT) and when restoring beats recomputing.
- The durability contract: what's fsynced before an ack, and what a crash can lose.
- LSM trade-offs: write vs. read vs. space amplification, and why key-value separation suits large blobs.
- Consistency choices per layer: Raft (linearizable) for the control plane, quorum-acked primary-backup for data, cache semantics for snapshots.
- How you proved correctness: model tests, fault-injecting file interfaces, deterministic simulation, a linearizability checker, a chaos suite.
