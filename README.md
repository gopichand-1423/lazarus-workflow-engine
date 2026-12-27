# Lazarus

A small Temporal-style durable workflow engine in Java 21. Workflows are plain code; they survive
server crashes and resume from their recorded history.

- **Deterministic replay** of workflow code, with non-determinism detection.
- **Effectively-once activities** over at-least-once delivery: leases, heartbeats, idempotency keys.
- **Fencing tokens** so that a server which has been taken over cannot write any more.
- **Deterministic simulation testing**: one seed drives the faults and a virtual clock, so a failing run
  can be replayed exactly.

## Quick start (Ubuntu 24.04)

```sh
sh scripts/setup-dev-env.sh      # as root: JDK 21, JUnit, gRPC, PostgreSQL 16, protoc plugin
make demo                        # a server dies mid-flight and a second one takes over
```

The demo runs in one process with an in-memory store. It shows activity bodies running more often than
their effects are applied: **an activity can run more than once**. Pass the activity context's
`idempotencyKey()` to whatever performs the side effect.

## Running a server

```sh
pg_ctlcluster 16 main start
make server ARGS="--port=7233 --migrate --pg-url='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'"
```

`--migrate` creates the tables, or adds the ones an older database lacks; the server refuses to start
on an out-of-date schema. `--activity-attempt-timeout=SECONDS` caps how long one attempt can keep its
lease by heartbeating (off by default). Starting
a second server on the same database takes over from the first. Workers must then reach the new one,
which this repository does not automate (no load balancer or discovery).

### Metrics

`--metrics-port=9464` serves Prometheus metrics at `/metrics` (off by default). It listens on
127.0.0.1 unless `--metrics-host` says otherwise, and has no authentication. Counters are per server
process and count only confirmed writes. Worth alerting on: `lazarus_server_fenced == 1`, a rising
`lazarus_activities_exhausted_total`, and `lazarus_history_append_failures_total{reason="unavailable"}`.

## Writing a workflow

```java
WorkflowFn order = (ctx, input) -> {
  byte[] charge = ctx.executeActivity("Charge", input).get(ctx);
  ctx.newTimer(Duration.ofHours(1)).get(ctx);   // survives restarts
  return ctx.executeActivity("Ship", charge).get(ctx);
};
```

Workflow code must be deterministic: no wall clock, randomness, I/O or threads of its own. Put those
in activities. See `cli/Demo.java` for wiring up workers, and `examples/paymentsaga` for a saga with
compensation.

## Testing

```sh
export LAZARUS_PG_URL='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'
make test      # without LAZARUS_PG_URL the PostgreSQL tests are skipped or not generated
make sim       # 2000 seeds with faults injected
make verify    # 200 seeds, each run twice, results must be identical
make simrun ARGS="--seed=7"
```

The network fault tests also need Toxiproxy, and are skipped without it:

```sh
sh scripts/toxiproxy.sh &        # downloads a pinned release on first use
LAZARUS_TOXIPROXY_URL=http://127.0.0.1:8474 make test
```

**The tests drop the Lazarus tables in that database.** Never point `LAZARUS_PG_URL` at data you want.

The simulator drives the engine with its own in-process driver. It does **not** exercise
`LazarusServer` or gRPC; those are covered by the e2e and server tests only.

CI (`.github/workflows/ci.yml`) has not been run yet.

## Network timeouts

Database: 10 s to connect and 30 s for a reply (override with `connectTimeout` and `socketTimeout` in the
URL). A session idle in a transaction for 10 s is ended, so a cut-off server cannot keep the shard locked.
Client: 30 s per call, and a silent connection is dropped by keepalive.

## Limitations

- One shard.
- No TLS or authentication. Do not expose the port.
- Attempts are counted when an activity is handed out. A lost response can use up an attempt whose
  body never ran.
- After a takeover, an activity on its last attempt gets one lease period (default 30 s) to report
  success. A longer-running one is declared failed, and a failure it reports loses its message.
- The attempt timeout cannot stop the old body, and a success it reports late is still accepted.
- A replaced server keeps running and can still hand out tasks until one of its writes is rejected.
- A workflow task that detects non-determinism is only logged by the worker.
- An exception thrown by workflow code fails the workflow.
- The attempt timeout is one server-wide setting, not per activity. No tracing or Grafana dashboard.

## Build notes

The `Makefile` uses the distribution's jars and is the tested build. `pom.xml` is **untested**: it was
written without access to Maven Central. Its versions follow the distribution packages where possible;
they are old, so check them for security advisories before deploying.
