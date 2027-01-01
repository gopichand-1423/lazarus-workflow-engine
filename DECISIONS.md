# Lazarus — Decisions, alternatives, constraints

## User-stated decisions (from the conversation)
- Brief: Temporal-style engine; deterministic replay, effectively-once activities, fencing; **DST as killer feature**; interfaces for clock/network/storage from day one.
- Milestone 1 = **in-process engine + DST first**, real Postgres/gRPC later. Postgres access via **sqlc** (Go era); local dev **Compose first, kind later**.
- Concurrency model: **Temporal-style coroutines** multiplexed by a deterministic dispatcher. First demo: **payment saga** (charge → reserve → ship + compensation).
- Working style: user wants options/questions up front, then "continue as you wish"; wants robustness over breadth.
- **Mid-project: user switched Go → Java** ("complete the project with Java"). Package root `dev.lazarus`. The Go tree is archived, not maintained.

## Technical decisions and why
| Decision | Why | Alternatives rejected |
|---|---|---|
| Workflow code runs in **workers**, server only persists decisions | matches "worker SDK replays history"; server stays simple and language-agnostic | run workflows in the server (simpler, not the brief) |
| Replay delivers completions **one at a time in recorded order** with per-decision **epochs** | eager resolution lost arrival order → correct selector/timeout races flagged non-deterministic (real bug found by a test) | resolve all known completions at match time |
| `NonDeterminismError` and `Dispatcher.Killed` extend `Error` | `catch (Exception)` in workflow code must not swallow them | `RuntimeException` |
| Non-determinism is a distinct state, **never persisted as WorkflowFailed** | a bad deploy must not permanently corrupt histories | record as failure |
| Coroutines = virtual threads + semaphore hand-off | exactly one runs at a time, fixed order ⇒ determinism; cheap enough to rebuild per tick | platform threads; async/CPS |
| `now()` via recorded side effect | replay-safe without a new event type | wall clock; task-start events |
| Timer cancellation is a **decision event** (TimerCancelled) | workflow originates it; must replay | treat as completion |
| Activity worker **never acks**; driver acks after durable persist | acking first loses results on storage faults | ack on success |
| Stable idempotency key = `workflowId:scheduledEventId` | survives redelivery; attempt count is unreliable | per-attempt random ids |
| `MaxAttempts` per activity, stored in history; bounded **deliveries** too | crashed workers never report failures, so only delivery counting stops poison pills | failure-count only |
| Retry backoff via `Queue.nackAfter`, doubling capped at 64× | simple, deterministic | jitter (not yet) |
| Server records completions/timer fires itself, then queues a workflow task | worker replay is the single place decisions are made | server calls into workflow |
| Timers are **derived from history**, no timer state | crash-safe by construction | separate timer table |
| Fencing = `shards.epoch`; append reads it `FOR SHARE`, takeover updates it | DB row locks make a stale commit impossible; mutation-tested earlier | check-then-write (provably racy; fails the commit-timestamp test) |
| Hash-partitioned `events` (16) by workflow id | brief: "sharded by workflow ID" | single table |
| Plain JDBC + hand-written SQL | sqlc is Go-specific; no jOOQ available offline | jOOQ/JPA |
| JSON events (JSONB) with hand-written Jackson tree codec | explicit, stable, deterministic output | Java serialization; annotation-driven mapping |
| Sim: single seeded RNG; every tick rebuilds Execution; 3 real engines; zombies act until rejected | constant crash-recovery + real fencing contention | scripted zombie writes |
| `FaultStore` draws RNG at the same points as `MemoryStore` | enables the **differential test** (memory vs Postgres byte-identical) — caught corruption the conformance suite missed | separate fault models |
| Ambiguous commits & worker crashes modelled | "ack lost after commit" is the classic driver bug | only pre-commit failures |
| Virtual time leaps only 25% of timer opportunities | otherwise every timeout race resolves for the timer | always jump |
| Stop simulation at first stale-commit violation | continuing replays corrupt history forever | run to the tick cap |
| StoreException family is unchecked | contract violations are programming/flow errors, keeps call sites clean | checked exceptions |
| Build with `javac` + Makefile against distro jars | Maven Central/Gradle unreachable from the dev sandbox | Maven/Gradle (pom.xml planned for normal machines, untestable here) |
| `protoc-gen-grpc-java` built from grpc-java v1.41.3 source with a one-line `java_names.h` shim | not packaged for Ubuntu; protobuf 3.21 renamed the header | hand-written stubs |
| In-memory task queues rebuilt from history on start (+ periodic sweep) | history is the only truth; queues are caches | persisted queue (milestone later) |

## Constraints and assumptions
- Dev sandbox: Ubuntu 24.04, only apt mirrors + GitHub reachable; **no Maven Central, no Docker, no Go proxy**. State outside `/mnt/user-data/outputs` is wiped unpredictably; PostgreSQL stops between commands (start it inside each command that needs it). `sh` is dash: no brace expansion, no `time`.
- Dependencies are old distro versions (gRPC 1.41.3, protobuf 3.21.12, JUnit console 1.9.1 with Jupiter 5.9.1) — APIs chosen accordingly.
- Tests needing PostgreSQL read `LAZARUS_PG_URL` and skip without it; they DROP/recreate the three tables.
- Plaintext and no auth unless the TLS and token flags are set; shards are assigned by hand. Queue semantics are at-least-once by design.
- Workflow code must be deterministic: no wall clock, randomness, own threads or I/O (use ctx.*).
- A fresh `Config`/registry must be built per simulator run (the saga's flake source holds a stateful RNG).

## Contradictions between discussion and the actual code (found while writing these docs)
Historical record from before 26 Dec; see PROGRESS.md for the current state.

1. Makefile advertises `demo` and `server`; **the classes do not exist**.
2. Earlier messages implied Java e2e was passing; on this rebuilt tree it ran for the first time here: **10/12**, poison test fails (Go's passed).
3. Brief/discussion: Compose + kind, Prometheus/Grafana, OTel, Toxiproxy, sqlc. **None exist for Java** (sqlc/compose/CI exist only in the Go archive; kind/metrics/OTel/Toxiproxy exist nowhere).
4. Mutation-test claims refer to a prior, lost Java tree; not re-verified on the current one.
5. The Go archive's README describes features (Compose, CI, gRPC demo) that the Java tree lacks.
6. `SimRun` flag names differ from the Go CLI (`--retry-backoff-seconds`, `--seed=`; no `-` single-dash flags documented).
7. Old checkpoint tarballs in outputs are incomplete (see PROGRESS.md); only `lazarus-java-handoff.tar.gz` is current.

## Added 26 Dec 2026
- Activity publishing is idempotent (`TaskQueue.enqueueIfAbsent`, keyed on workflow id + payload); a second
  entry would carry its own delivery count. Workflow tasks are NOT deduplicated after a new event: a leased
  task may hold older history.
- After any append that may have committed, queue a workflow task; a spurious one only costs a replay.
- Lease tokens carry the fencing token, so they differ between servers without extra randomness.
- Attempt counts live in their own table, not in history (chosen by the owner): history and replay are
  unchanged. The count is saved before hand-out, so an uncertain write can lose an attempt, never add one.
- A new server waits one activity lease before failing an activity whose attempts are used up.
- A failure report counts only from the current lease holder; a success is accepted from any attempt.
- The attempt timeout is server-wide; a per-activity one would change the history format.
- Database and client calls are time-bounded. `idle_in_transaction_session_timeout` is what protects
  takeover: timeouts in a partitioned server cannot release locks it holds in the database.
- TLS before multiple shards. One shared bearer token, checked by an interceptor wrapped around the
  services; refused without TLS. Plaintext stays the default so existing setups keep working.
- Shards: fixed assignment, CRC32 placement, count recorded in the database and immutable. Losing one
  shard to another server stops only that shard. Reads may be served by any server.
