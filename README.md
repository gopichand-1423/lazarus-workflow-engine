# Lazarus

[![CI](https://github.com/gopichand-1423/lazarus-workflow-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gopichand-1423/lazarus-workflow-engine/actions/workflows/ci.yml)

A small Temporal-style durable workflow engine in pure Java 21 (gRPC, Protobuf, PostgreSQL JDBC—no heavy frameworks). Workflows are plain code; they survive server crashes and resume from their recorded history.

- **Deterministic replay** of workflow code, with non-determinism detection.
- **Effectively-once activities** over at-least-once delivery: leases, heartbeats, idempotency keys.
- **Fencing tokens** so that a server which has been taken over cannot write any more.
- **Deterministic simulation testing**: one seed drives the faults and a virtual clock, so a failing run can be replayed exactly.

## Architecture

```mermaid
flowchart LR
    Client["Client / ShardRouter"] -->|gRPC + TLS / Token| Server["LazarusServer (Shard Owner)"]
    Worker["Workflow & Activity Workers"] <-->|Poll, Heartbeat, Complete| Server
    Server <-->|Fenced Appends & Leases| PG[("PostgreSQL 16 (History & State)")]
    Server -.->|/metrics| Prom["Prometheus"]
```

## Writing a workflow

```java
WorkflowFn order = (ctx, input) -> {
  byte[] charge = ctx.executeActivity("Charge", input).get(ctx);
  ctx.newTimer(Duration.ofHours(1)).get(ctx);   // survives restarts
  return ctx.executeActivity("Ship", charge).get(ctx);
};
```

Workflow code must be deterministic: no wall clock, randomness, I/O or threads of its own. Put those in activities. See `cli/Demo.java` for wiring up workers, and `examples/paymentsaga` for a saga with compensation.

## Quick start (Ubuntu 24.04)

```sh
sh scripts/setup-dev-env.sh      # as root: JDK 21, JUnit, gRPC, PostgreSQL 16, protoc plugin
make demo                        # a server dies mid-flight and a second one takes over
```

The demo runs in one process with an in-memory store. It shows activity bodies running more often than their effects are applied: **an activity can run more than once**. Pass the activity context's `idempotencyKey()` to whatever performs the side effect.

## Quick start (Docker Compose)

For macOS, Windows or Linux with Docker (Compose v2):

```sh
docker compose up --build -d
curl http://127.0.0.1:9464/metrics      # PowerShell: curl.exe
docker compose logs lazarus
docker compose down                     # add -v to delete the database too
```

This starts PostgreSQL 16 and a server on `127.0.0.1:7233`. It runs no workers, so connect your own. **The server here is plaintext and unauthenticated**, which is why both ports are published on loopback only.

## Running a server

```sh
pg_ctlcluster 16 main start
make server ARGS="--port=7233 --migrate --pg-url='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'"
```

`--migrate` creates the tables, or adds the ones an older database lacks; the server refuses to start on an out-of-date schema. `--activity-attempt-timeout=SECONDS` caps how long one attempt can keep its lease by heartbeating (off by default). Starting a second server on the same database takes over from the first. Workers must then reach the new one, which this repository does not automate (no load balancer or discovery).

### Metrics

`--metrics-port=9464` serves Prometheus metrics at `/metrics` (off by default). It listens on `127.0.0.1` unless `--metrics-host` says otherwise, and has no authentication. Counters are per server process and count only confirmed writes. Worth alerting on: `lazarus_server_fenced == 1`, a rising `lazarus_activities_exhausted_total`, and `lazarus_history_append_failures_total{reason="unavailable"}`.

### TLS and the access token

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 90 -subj /CN=lazarus \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' -keyout key.pem -out cert.pem
openssl rand -hex 24 > token && chmod 600 key.pem token
make server ARGS="--tls-cert=cert.pem --tls-key=key.pem --token-file=token --pg-url='jdbc:...'"
```

Clients connect with `LazarusClient.connectTls(host, port, Path.of("cert.pem"), token)`; pass `null` for the certificate to use the JVM's authorities. The token may also come from `LAZARUS_TOKEN`. **Without these flags the server is plaintext and open to anyone who can reach it.** There is one token with full access, and changing it or the certificate needs a restart. With the `Makefile` build, TLS needs `libnetty-tcnative` (the setup script installs it).

### Multiple shards

```sh
make server ARGS="--port=7233 --shard-count=4 --shards=0-1 --pg-url='jdbc:...'"
make server ARGS="--port=7234 --shard-count=4 --shards=2-3 --pg-url='jdbc:...'"
```

The first server to use a database fixes the shard count for good (a database used before sharding has 1). Assignment is manual: if a server dies, something must start a replacement with the same shards, and a shard nobody serves simply stalls. Clients use `ShardRouter.connect(4, "0-1=host:7233;2-3=host:7234", LazarusClient::connect)`: send calls about a workflow to `forWorkflow(id)`, and run workers against every client in `servers()`.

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

The simulator drives the engine with its own in-process driver. It does **not** exercise `LazarusServer` or gRPC; those are covered by the e2e and server tests only.

CI (`.github/workflows/ci.yml`) runs the suite with both the Makefile build and Maven (`mvn -B verify`).

## Benchmarks

`cli/Benchmark.java` starts a gRPC server, workflow and activity workers, and a client in one process, talking over loopback. Each workflow runs a chain of activities that echo their input. The load is closed-loop: `--concurrency` client threads each start a workflow, wait for it, then start the next.

| Mode | What it exercises | What it leaves out |
|---|---|---|
| `memory` (default) | gRPC, the server, replay, the task queue | Database I/O and durability |
| `postgres` | All of the above, with `PostgresStore` | A real network between client, server and database |

```sh
make bench
make bench ARGS="--mode=postgres --migrate --pg-url='jdbc:postgresql://127.0.0.1:5432/lazarus_bench?user=lazarus&password=lazarus'"
```

Flags: `--workflows=200`, `--warmup=20` (not measured), `--concurrency=8`, `--activities=2`, `--timeout=60` (seconds per workflow). The exit code is non-zero if any workflow fails.

**Use a database of its own for `postgres` mode** (`su postgres -c "createdb -O lazarus lazarus_bench"` after the setup script). The benchmark takes over the shard like any new server, so it would fence off a server already using that database, and it leaves its workflow history behind.

Latency runs from the start call until the client sees the workflow completed. The client checks every 5 ms and the server's long poll checks an empty queue every 10 ms, so these figures include that waiting and are not a measure of raw engine speed.

### Results

| Mode | Workflows | Concurrency | Activities/workflow | Elapsed (s) | Workflows/sec | Activities/sec | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| memory | 200 | 8 | 2 | 2.93 | 68.3 | 136.6 | 119.9 | 170.2 | 181.0 | 195.0 |
| postgres | 200 | 8 | 2 | 7.89 | 25.4 | 50.7 | 272.6 | 540.9 | 778.0 | 788.3 |

Test environment: GitHub Codespaces (2 vCPU, Linux amd64), Eclipse Temurin Java 21.0.13.1 & PostgreSQL 16 (Docker Compose), 2027-01-02.


## Network timeouts

Database: 10 s to connect and 30 s for a reply (override with `connectTimeout` and `socketTimeout` in the URL). A session idle in a transaction for 10 s is ended, so a cut-off server cannot keep the shard locked. Client: 30 s per call, and a silent connection is dropped by keepalive.

## Limitations

- Shards are assigned by hand; no automatic failover, rebalancing or request forwarding.
- TLS and the token are opt-in. No client certificates, per-client identities or roles; the metrics port has neither TLS nor authentication.
- Attempts are counted when an activity is handed out. A lost response can use up an attempt whose body never ran.
- After a takeover, an activity on its last attempt gets one lease period (default 30 s) to report success. A longer-running one is declared failed, and a failure it reports loses its message.
- The attempt timeout cannot stop the old body, and a success it reports late is still accepted.
- A replaced server keeps running and can still hand out tasks until one of its writes is rejected.
- A workflow task that detects non-determinism is only logged by the worker.
- An exception thrown by workflow code fails the workflow.
- The attempt timeout is one server-wide setting, not per activity. No tracing or Grafana dashboard.

## Build notes

The `Makefile` builds against Ubuntu 24.04 distribution jars for fast, offline-friendly local runs; `pom.xml` provides a standard Maven build aligned to those same dependency versions. Check pinned dependency versions for security advisories before deploying.

## License

[MIT](LICENSE)
