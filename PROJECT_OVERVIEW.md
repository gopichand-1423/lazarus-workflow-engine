# Lazarus — Project Overview

## What it is
**Lazarus** is a Temporal-style *durable workflow engine*: workflows are plain code that survives crashes and
resumes exactly where it stopped. State is never kept live; it is rebuilt by **replaying an event-sourced history**.
The package root is `dev.lazarus`. Currently implemented in **Java 21** (the project was started in Go and
migrated to Java at the user's request; see DECISIONS.md and the "Go archive" note below).

## Problem statement
Multi-step processes (payments, onboarding, LLM-agent pipelines) span services and days. Hand-rolled state
machines on cron, queues and DB flags lose steps and double-execute side effects.

## Limitations of the existing approach (what Lazarus addresses)
- State machines scattered over cron + queues + flags: steps are lost on crashes, and recovery logic is bespoke.
- At-least-once queues re-run side effects (double charges) unless every step is carefully idempotent.
- After failover, a stale owner ("zombie") can keep writing and corrupt state.
- Code changes mid-flight silently diverge from what already happened.
- Concurrency/time/randomness make workflow code non-reproducible, so bugs cannot be replayed.

## Proposed solution (the three hard problems from the brief)
1. **Deterministic replay**: time, randomness and concurrency are intercepted (`CommandSink`, deterministic
   coroutine `Dispatcher`); **non-determinism after code changes is detected** and never persisted as a failure.
2. **Effectively-once activities over at-least-once delivery**: leased task queue, heartbeats, stable
   **idempotency keys** (derived from the scheduling event id), bounded redelivery, ack-after-persist.
3. **Shard ownership with fencing tokens**: a stale owner cannot write after failover (enforced in SQL via row locks).

**Killer feature — deterministic simulation testing (DST), FoundationDB-style**: the whole cluster runs in one
thread of control on a virtual clock with simulated storage/network faults drawn from one seeded RNG; invariants
(e.g. "no workflow completes twice") are checked; every failing seed replays exactly. Clock/network/storage sit
behind interfaces from day one.

## Main features (all verified in code; see PROGRESS.md for test status)
- Event-sourced history, replay engine with ordered completion delivery and epoch checks.
- Workflow SDK: activities (per-activity `maxAttempts`), durable timers, timer cancellation, selectors (races),
  child coroutines (`ctx.go`), side effects, deterministic `now()`.
- Stores: in-memory (used by the simulator) and **PostgreSQL** (hash-partitioned history, SQL fencing); both pass
  one shared conformance suite.
- Leased at-least-once task queue with retry backoff and poison-pill bounding.
- gRPC service (Frontend + WorkerService), worker SDK (workflow worker replays locally; activity runner).
- Durable timer service and startup recovery in the server.
- DST harness with fault injection: storage unavailability, **ambiguous commits** (write lands, ack lost),
  dropped/duplicated tasks, worker crashes, **failover with three real competing engines**.
- CLI `SimRun` (sweep seeds / replay one seed / verify determinism).

## Technology stack
| Area | Choice |
|---|---|
| Language/runtime | Java 21 (virtual threads), plain `javac` + Makefile (no Maven/Gradle in the dev sandbox) |
| RPC | gRPC-Java 1.41.3, protobuf 3.21.12 (`proto/lazarus.proto`, generated into `gen/`) |
| Persistence | PostgreSQL 16 via JDBC (pgjdbc 42.7.2), JSONB events |
| JSON | Jackson 2.14 (tree model, hand-written `EventCodec`) |
| Tests | JUnit 5 (console standalone jar), seeded simulation, property test, differential test |
| Planned but NOT built | Prometheus/Grafana, OpenTelemetry, Toxiproxy, Docker Compose / kind for Java |

## Reference artifacts
- **Go archive**: `/mnt/user-data/outputs/lazarus.tar.gz` — the earlier, complete Go implementation (engine, DST,
  Postgres+sqlc, gRPC, e2e, demo, README, CI/compose files; its e2e poison test passes). Reference only; do not extend.
- Java source of truth: this directory.
