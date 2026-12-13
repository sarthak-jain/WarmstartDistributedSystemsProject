# warmstart — design decisions and tradeoffs

This file is a running log. Append to it after every milestone; never rewrite history —
if a decision gets reversed, add a new entry that supersedes the old one and say why.

---

## Architecture

### System components

```mermaid
flowchart TB
    Browser["Browser"]

    subgraph UI["Console (one web UI) — Vite + TS + Chart.js"]
        Chat["Chat panel + trace waterfall"]
        Topology["Topology panel"]
        Timeline["Live event timeline"]
        Charts["Charts & chaos controls"]
    end
    Browser <--> UI

    subgraph GW["Gateway (Go)"]
        API["/v1/chat/completions (SSE)"]
        Router["Router: round-robin / least-loaded / prefix-affinity"]
        Admission["Admission control + per-worker queues"]
        EventBus["Event fan-in -> GET /events"]
    end
    UI -- "SSE /events, REST /api/*" --> GW

    subgraph W1["Worker 1"]
        LS1["llama-server"]
        AG1["agent (Go): save/restore, chunk, checksum"]
    end
    subgraph W2["Worker 2"]
        LS2["llama-server"]
        AG2["agent"]
    end
    subgraph W3["Worker 3"]
        LS3["llama-server"]
        AG3["agent"]
    end
    GW --> W1
    GW --> W2
    GW --> W3

    subgraph Store["KV store (Java) — N storage nodes"]
        WAL["WAL (CRC32C, group commit)"]
        Memtable["Memtable (skip list)"]
        SSTables["SSTables (bloom filter, compaction)"]
        VLog["Value log (snapshot chunks, WiscKey-style)"]
        Tiers["RAM tier <-> disk tier"]
        WAL --> Memtable --> SSTables
        Memtable --> VLog
        Tiers -.-> SSTables
    end
    AG1 & AG2 & AG3 -- "gRPC smart client" --> Store

    subgraph Control["Control plane (Java) — 3-node Raft"]
        Raft["membership · shard map + epochs · failover · leases/fencing"]
    end
    Store <--> Control
```

### Warm-start request flow (the core value proposition, M4)

```mermaid
sequenceDiagram
    participant U as Browser
    participant G as Gateway
    participant W as Worker (llama-server + agent)
    participant S as KV store

    U->>G: POST /v1/chat/completions (stream)
    G->>G: compute prefix chain h_k = SHA-256 chain
    G->>S: Get(meta/h_k)
    alt snapshot exists and prompt length > break-even length
        S-->>G: SnapshotMeta
        G->>W: route request, pass snapshot key
        W->>S: GetStream(chunk/h_k/*)
        S-->>W: chunks + CRC32C
        W->>W: verify CRC per chunk, SHA-256 whole file
        alt checksums ok
            W->>W: write slot file, POST /slots/{id}?action=restore
            Note over W: warm start — prefill skipped for cached prefix
        else mismatch
            W->>W: emit checksum.mismatch, fall back to full recompute
        end
    else cold (no snapshot, or prompt too short to be worth restoring)
        G->>W: route request (round-robin / least-loaded)
    end
    W->>U: stream tokens over SSE
    W->>W: POST /slots/{id}?action=save
    W->>W: chunk (4 MiB), CRC32C each chunk, SHA-256 whole file
    W->>S: PutStream(chunk/h_k/*)
    W->>S: Put(meta/h_k)
    Note over S: meta written LAST — that write is the commit point;<br/>a snapshot with chunks but no meta is invisible and gets GC'd
```

### Module boundaries (fixed, see docs/SPEC.md section 4 for the full tree)
- `gateway/` (Go) — routing, admission, SSE fan-out, console static assets.
- `agent/` (Go) — sidecar per worker: llama.cpp slot save/restore, chunking, checksums, store client.
- `loadgen/` (Go) — synthetic chat/RAG/agent workloads for benchmarking.
- `store/` (Java, Gradle multi-module) — `engine` (WAL/LSM/vlog/tiers), `node` (gRPC server, replication, scrubber), `control` (Raft, shard map), `client` (smart client shared by Go and Java callers).
- `proto/` — `warmstart.proto`, the one schema both languages compile against.
- `ui/` — Vite + TS + Chart.js console, built and embedded into the gateway binary via `go:embed`.
- `deploy/`, `chaos/`, `bench/` — compose files, fault scenarios, benchmark scripts/results.

---

## Decisions log

### D0 — Two-language split: Go for inference path, Java for storage path
**Decision:** gateway/agent/loadgen in Go; store engine/node/control-plane in Java 21.
**Why:** Go is what the inference-routing ecosystem (llm-d, Kubernetes Inference Gateway)
is written in, so the gateway/agent code looks like real prior art. Java is the strongest
language for the author and carries the deepest, most interview-relevant code (WAL, LSM,
Raft) — worth the friction of a second language and a shared `.proto` boundary.
**Tradeoff:** two toolchains, two test frameworks, a cross-language wire contract to keep
in sync. Mitigated by keeping *all* cross-language contact through `proto/warmstart.proto`
and gRPC — nothing else crosses the language boundary.

### D1 — SSE, not WebSockets, for the console and token streaming
**Decision:** every live-update surface (`/v1/chat/completions` streaming, `/events`) is
Server-Sent Events over plain HTTP, not WebSockets.
**Why:** every stream in this system is server -> client only (tokens, structured events).
Nothing the browser sends needs to ride the same connection — chat requests and chaos
actions are ordinary POSTs. SSE gives that unidirectional case for free: plain HTTP/1.1
(no upgrade handshake to reason about), automatic reconnect with `Last-Event-ID` built into
`EventSource`, trivial to proxy/cache/inspect with curl, and no extra library on the Go
server side. WebSockets would add bidirectional plumbing this system never uses.
**Tradeoff:** if a future feature needs client -> server push on the same channel (e.g.
interactive chaos scripting), that goes over a separate REST call, not multiplexed onto
the SSE connection. Acceptable — no such feature is planned.

### D2 — Content-addressed snapshot keys, meta-write-last as the commit point
**Decision:** snapshot key = `h_k`, the SHA-256 prefix-chain hash (section 5.1). The agent
writes all `SnapshotChunk` records first, and `SnapshotMeta` last.
**Why:** content addressing means identical prefixes always hash to the same key, so
repeated conversations dedupe automatically with no explicit dedup logic. Writing meta
last makes it the atomic commit point: a reader that finds meta can trust every chunk it
points to exists; a crash mid-upload leaves orphaned chunks with no meta pointing at them,
which is simply garbage for a future GC pass to reclaim, never a half-valid snapshot that
could be restored into a model.
**Tradeoff:** orphaned chunks from interrupted uploads need a GC sweep (introduced with the
value log in M3/M4) — accepted, since the alternative (meta-first) risks restoring a
snapshot whose chunks are incomplete.

### D3 — No RocksDB; the storage engine is built from scratch
**Decision:** WAL, memtable, SSTables, compaction, and the value log are hand-written in
Java — no embedded engine (RocksDB, LevelDB, etc.) is used anywhere in `store/engine`.
**Why:** the explicit point of this project is to *be* the RocksDB-like part. Using one
would remove the milestones (M2, M3) that carry the deepest interview-relevant content.
**Tradeoff:** more time, more bugs to find ourselves — mitigated by model-based testing
against a reference `TreeMap` and fault-injecting file interfaces (see M2/M3 "done when").

---

## Status

| Milestone | Status |
|---|---|
| M0 Foundations | Not started — plan below, pending go-ahead |
| M1–M11 | Not started |
