# warmstart

A distributed KV-cache platform for LLM inference, built from scratch: a gateway and
worker agents (Go) in front of llama.cpp, backed by a hand-written, sharded, replicated,
crash-safe key-value store (Java) with a Raft-based control plane. The point of the
system is **warm starts** — persisting and restoring the model's KV cache so a returning
conversation skips recomputing its prompt — but the real content is the storage engine,
replication, and consensus underneath it.

One web console, fed by Server-Sent Events, shows the whole system live: tokens
streaming, cache hits, WAL appends, replication acks, failovers, and repairs.

Status: **pre-M0** — see [`docs/DESIGN.md`](docs/DESIGN.md) for architecture and
[`docs/SPEC.md`](docs/SPEC.md) for the full spec. Milestone plan below.

## Architecture

```mermaid
flowchart LR
    Browser["Browser"] <--> UI["Console (SSE)"]
    UI <--> GW["Gateway (Go)\nrouting · admission · SSE fan-in"]
    GW --> W["Workers: llama-server + agent (Go)"]
    W -- "gRPC" --> Store["KV store (Java)\nWAL -> LSM -> vlog, RAM/disk tiers"]
    Store <--> Control["Control plane (Java)\n3-node Raft: shard map, failover, leases"]
```

See `docs/DESIGN.md` for the full component diagram and the warm-start request
sequence diagram.

## Milestones

| Milestone | Goal | Target finish | Status |
|---|---|---|---|
| M0 | Foundations: repo, toolchain, empty skeleton, event bus | 2026-12-02 | Planned |
| M1 | Streaming inference through the gateway | 2026-12-06 | Not started |
| M2 | WAL + crash recovery | 2026-12-13 | Not started |
| M3 | LSM engine + value log | 2026-12-24 | Not started |
| M4 | Warm starts (MVP) | 2027-01-04 | Not started |
| M5 | Routing + backpressure | 2027-01-11 | Not started |
| M6 | Tiered caching | 2027-01-18 | Not started |
| M7 | Sharding | 2027-01-25 | Not started |
| M8 | Replication + repair | 2027-02-08 | Not started |
| M9 | Raft control plane | 2027-02-25 | Not started |
| M10 | Chaos suite | 2027-03-04 | Not started |
| M11 | Benchmarks + write-ups | 2027-03-11 | Not started |

## Running it

TBD — comes online in M0 (`docker-compose up` bringing up workers, gateway, and the
console) and grows with each milestone.

## Docs

- [`docs/SPEC.md`](docs/SPEC.md) — the full project spec (milestones, data model, APIs, event schema).
- [`docs/DESIGN.md`](docs/DESIGN.md) — architecture diagrams and the decisions/tradeoffs log.
- [`docs/JOURNAL.md`](docs/JOURNAL.md) — what broke, what we learned, in date order.
- [`CLAUDE.md`](CLAUDE.md) — working rules for AI-assisted development on this repo.
