# warmstart — journal

Running log of what broke, what surprised us, and what we learned, in date order.
Append only; don't edit old entries except to fix a typo.

---

## 2026-11-27 — repo setup
- Read `docs/SPEC.md` (the full project spec) end to end.
- Created `CLAUDE.md`, `docs/DESIGN.md` (with architecture + warm-start sequence
  diagrams and the first four design decisions), this file, and a milestone plan.
- Repo currently still has the default IntelliJ single-module Java skeleton
  (`src/Main.java`, `WarmstartDistributedSystemsProject.iml`) — this gets replaced by
  the real multi-module layout (section 4 of the spec) as part of M0.
- Not started: M0 implementation (toolchain setup, `warmstart.proto`, event bus,
  docker-compose skeleton). Waiting on go-ahead per CLAUDE.md's "propose, then
  implement" rule.

## 2026-12-12 — repo published to GitHub
- First commit, and the repo is now on GitHub (public).
- Dropped the default IntelliJ skeleton: `src/Main.java` deleted, and `.idea/` +
  `*.iml` are now gitignored (still on disk locally, so the IDE still opens the
  project — they're just machine-specific, not part of the system).
- M0 is still partly done: `proto/warmstart.proto` and `gateway/internal/events`
  (bus, SSE, heartbeat) exist; the Gradle build, `store/`/`agent/` modules, and
  docker-compose do not. Nothing builds end to end yet.
