# Lazarus — Progress (as verified on the rebuilt Java tree)

## Verification baseline
Full run `make test` with PostgreSQL 16 (`track_commit_timestamp=on`) and `LAZARUS_PG_URL` set:
**90 tests found, 88 pass, 2 fail** (both = the e2e poison test, memory + postgres). Sources: 47 main, 15 test, 34 generated.
`make sim` (2000 seeds) and `make verify` (200 seeds) passed earlier in this tree before the server/SDK were added;
they were not re-run after, but the simulator code is unchanged since.

## Fully implemented AND covered by passing tests
- **History/codec**, **clock**, **storage** (Store contract + MemoryStore + PostgresStore), **queue** (contract + MemoryQueue).
  Shared `StoreContract`/`QueueContract` suites pass on every implementation (memory, PostgreSQL).
- **Dispatcher** (determinism over 25 runs, close/unwind, no further code after close, child-exception failure, catch-all can't swallow kill).
- **Replay engine** (resume after crash, non-determinism detection incl. child coroutines & missing commands, timers, cancellation,
  completion-order regression, activity options, failure surfacing) + **property test** (300 random workflows, ~9.3k crash/resume points, byte-identical; replay idempotence).
- **Activity layer** (stable idempotency key across redelivery, heartbeat, poison-pill guard, driver-owned ack).
- **Simulator + saga** (DST: 300 seeds, all faults, zero violations; broken-fencing and injected double-completion caught and reproducible;
  heavy-fault sweep; self-determinism over 60 seeds; thread-leak check; per-activity retry; poison bounded; timers durable/ordered).
- **PostgreSQL**: conformance suite; 24-way append race (exactly one winner); takeover race vs. stale writer incl. commit-timestamp check;
  engine+saga end-to-end on SQL; simulator sweep (60 seeds); **memory-vs-Postgres differential (40 seeds byte-identical)**; determinism.
- **gRPC e2e (real TCP, real clock), memory + postgres, 10 of 12 pass**: workflows with durable timers; worker-crash redelivery;
  retry with backoff; whole-server restart recovery (no duplicate completions); zombie server fenced off.
- `SimRun` CLI (sweep/replay/verify) — ran successfully earlier in this session.

## Partially implemented
- **Server/SDK**: functional and e2e-tested, but see bug #1; non-determinism in a worker is only logged (no RPC to fail a workflow task);
  task queues + retry counters are in-memory; timer/sweep loops scan all open workflows each interval.
- **Build/dev tooling**: Makefile has `demo` and `server` targets whose classes do not exist (bug #2). `scripts/setup-dev-env.sh` works.

## Not implemented
- `cli/ServerMain.java`, `cli/Demo.java` (referenced by Makefile). `README.md`, `pom.xml`, CI workflow, `docker-compose.yml` for the Java tree.
- Prometheus/Grafana metrics, OpenTelemetry tracing, Toxiproxy network-fault tests, kind/Kubernetes, multiple shards, TLS/auth,
  per-attempt activity timeouts, retry jitter, non-retryable error classes, real persisted timer *service* (timers are derived from history), simulator coverage of the gRPC layer.

## Current stage
Core engine, DST, PostgreSQL store, gRPC service and worker SDK exist and pass tests, **except** one unresolved e2e failure.
Next is: fix/diagnose that failure, then finish user-facing deliverables (server main, demo, README, pom), then observability.

## Known bugs / unresolved issues
1. **E2E `poisonActivityFailsTheWorkflow` fails on both backends**: `the poison task must be handed out exactly the limit (2) times ==> expected: <2> but was: <3>`.
   The Go version of this test passed. **Unverified hypothesis**: `LazarusServer.sweepOrphans` (test sets `sweepEvery`=400 ms) re-enqueues the unresolved activity as a
   NEW queue entry (`MemoryQueue.enqueue` always creates `deliveryCount=0`), so a third hand-out occurs with a reset delivery count. Not confirmed — reproduce first.
2. `make demo` / `make server` fail (classes missing).
3. E2E tests use wall-clock timing (150 ms timers, 300 ms leases); only run once on this tree (10/12 pass) — flakiness unknown.
4. Mutation tests (engine ordering, Postgres `FOR SHARE`, timestamp truncation) were run on the earlier tree that was lost to a sandbox reset; **not re-run** on the rebuilt tree.
5. `make test-one SELECT="--select-method=…"` fails on package-private test methods; use `--select-class=`.
6. A runtime exception in workflow code fails the workflow (Temporal would retry the task). `ActivityRunner` catches `Throwable`.
7. Process hazards: sandbox resets wipe everything except `/mnt/user-data/outputs`; PostgreSQL stops between shell commands; `scripts/checkpoint.sh` defaults `MIN_FILES=1` (weak guard).

## Exact next steps
1. `cd /home/claude/lazarus-java && sh scripts/setup-dev-env.sh` (if tools missing); start PG; `export LAZARUS_PG_URL=…`.
2. Reproduce bug #1: `make test-one SELECT="--select-class=dev.lazarus.e2e.E2ETest"`. Confirm/refute the sweep hypothesis (e.g. log hand-outs with delivery counts, or run with a large `sweepEvery`).
   Fix in server (likely: do not re-enqueue an activity that already has a live/leased task, or track delivery per `scheduledEventId` server-side). Re-run the whole suite.
3. Write `cli/ServerMain.java` (flags `--port`, `--pg-url`, `--migrate`) and `cli/Demo.java` (in-process cluster, kill server mid-flight, takeover), matching the Makefile targets.
4. Write `README.md` and `pom.xml` (pom untestable offline here — say so); optionally CI + docker-compose.
5. Re-run mutation checks on this tree; re-run `make sim` / `make verify`.
6. Then roadmap: Prometheus/OTel, Toxiproxy tests, kind, multiple shards, per-attempt timeouts.
