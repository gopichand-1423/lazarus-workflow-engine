# Lazarus — Progress

## Maven verification (1 Jan 2027)
- Full Maven suite: 141 passed, 0 failed, 0 skipped on Java 25 with PostgreSQL 16 (`track_commit_timestamp=on`) and Toxiproxy.
- Includes `PostgresSimulationTest`, `PostgresConcurrencyTest`, `NetworkFaultTest`, `SecurityTest`, `ShardingTest`, and `ReplayPropertyTest`.
- `pom.xml` targets Java 21 using `maven.compiler.release`; this configuration compiled and passed on Java 25.
- Offline workspace recheck: 101 passed, 0 failed, 32 skipped because PostgreSQL and Toxiproxy were not listening here; the unit, DST, E2E, security, sharding, and replay-property tests passed.
- gRPC 1.41.3 pins transitive Netty 4.1.52.Final, which emits the Java 25 `sun.misc.Unsafe` deprecation warning. No dependency upgrade was made in this hardening step.
- GitHub Actions' Maven job now starts PostgreSQL and Toxiproxy before `mvn verify`. The workflow is configured for push and pull request events; its current run has not yet been observed.

## Verification baseline (30 Dec 2026)
- `make test` with PostgreSQL 16: 134 pass, 7 network tests skipped; those 7 pass when run with Toxiproxy.
  Sources: 54 main, 21 test, 34 generated.
- `make sim` and the CI delivery-limit sweep (2000 seeds each): no violations. `make verify` (200 seeds): identical across two runs.
- These are local runs, not CI. The Maven build has not been run on this code.
- `make demo` runs; `ServerMain` was smoke-tested with `kill -9` and takeover on PostgreSQL.

## Implemented
History/codec, clock, store (memory, PostgreSQL), leased queue, dispatcher, replay engine, activity layer,
simulator + payment saga, gRPC server and workers, `SimRun`, `ServerMain`, `Demo`, README.
`pom.xml` and CI: the owner reported both CI jobs passing before TLS was added.

## Mutation checks on this tree
| Mutation | Result |
|---|---|
| Replay resolves completions eagerly | caught (7 tests) |
| Postgres `FOR SHARE` -> plain read | caught by `PostgresConcurrencyTest`, 10/10 runs |
| Postgres store truncates timestamps to microseconds | SURVIVED all 99 tests; added `StoreContract.timestampsRoundTripToTheNanosecond`, now caught |
| Each server fix of 26 Dec reverted | caught by `LazarusServerTest` |

## Fixed 26 Dec (all in the server / queue)
- Sweep duplicated queued or leased activities, resetting delivery counts (the poison e2e failure).
- Commit-but-Unavailable could leave a workflow with no workflow task (hung until restart).
- After a failed decision append, another writer's event could be taken for ours.
- Lease tokens repeated across server instances.

## Fixed 26 Dec (simulator)
- Sweep duplicated queued activities (an activity with limit 1 could run twice).
- Sweep re-published abandoned activities of a closed workflow after a lost terminal ack.
- Seeds produce different runs than before these fixes.

## Item 3 (26 Dec)
Attempts are persisted in `activity_attempts` (fenced, counted before hand-out) and replace both
in-memory counters. `Options.attemptTimeout` caps a lease despite heartbeats. Seven safeguards were
mutation-checked; each removal fails a test. The simulator does not use the new table.

## Metrics
`server/Metrics` + `MetricsEndpoint`, `ServerMain --metrics-port`. Checked with `promtool check metrics`
and a live Prometheus 2.45 scrape (not part of `make test`).

## Network faults (item 5)
`src/test/java/dev/lazarus/chaos` (needs `LAZARUS_TOXIPROXY_URL`). Found and fixed: no database timeouts;
a pool waiter stuck for good; a partitioned server's open transaction blocking takeover; no client
deadline; dead gRPC connections reused. The server has no keepalive of its own towards clients. The storm
test checks liveness: its fault schedule is seeded, thread timing is not.

## TLS and auth
`ServerMain --tls-cert --tls-key --token-file` (or `LAZARUS_TOKEN`), `server/TokenAuth`,
`LazarusClient.connectTls`, `SecurityTest`. The Makefile build needs netty-tcnative for ALPN; the Maven
build relies on the JDK and is checked only by CI.

## Multiple shards (fixed assignment, chosen by the owner)
`storage/Sharding` (CRC32 mod N; never change it), `Store.claimShardCount` (table `cluster`), per-shard
fences and loss in `LazarusServer`, `sdk/ShardRouter`, `ServerMain --shard-count --shards`, `ShardingTest`.
Six safeguards mutation-checked. Limits: simulator is single-shard; the timer scan queries once per owned
shard per tick; no router-level retry or reload. CI has not run this code.

## Next
Only `kind` is left of the roadmap items listed as next (needs Docker, unavailable in the sandbox).
Also never built: OpenTelemetry, Grafana dashboard, per-activity timeouts.

## Roadmap (order chosen 26 Dec)
1. Simulator test gaps (done). 2. CI (done). 3. Per-attempt timeouts and persisted
delivery counts (done). 4. Prometheus (done), then OpenTelemetry (not started). 5. Toxiproxy (done). 6. TLS/auth (done, moved ahead), then multiple shards (done), then kind.

## Known issues
1. After a takeover, a last attempt has only one lease period to report (heartbeats cannot renew it on
   the new server). `activity_attempts` rows are never deleted.
2. The simulator does not exercise `LazarusServer`. Its delivery-limit check is off when network
   duplication is on (a duplicated task has its own count).
3. A replaced server keeps dispatching until one of its writes is rejected.
4. Non-determinism in a worker is only logged; a workflow code exception fails the workflow.
5. `enqueueIfAbsent` and the sweep scan linearly (quadratic with many open activities).
6. e2e tests use wall-clock timing.

## Not implemented
docker-compose, Grafana, OpenTelemetry, kind, per-activity timeouts, retry jitter, non-retryable errors, persisted timer service.

## Environment
- Only apt mirrors and GitHub reachable; no Maven Central, no Docker. Distro versions: gRPC 1.41.3,
  protobuf 3.21.12, JUnit 5.10.1.
- State outside `/mnt/user-data/outputs` can be wiped; PostgreSQL stops between commands; `sh` is dash;
  a command is killed after 300 s.
- PostgreSQL tests read `LAZARUS_PG_URL`, skip without it, and DROP the tables.
