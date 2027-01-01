# CLAUDE.md — Lazarus (Java durable workflow engine)

Read first: `PROJECT_OVERVIEW.md` (why), `ARCHITECTURE.md` (how), `PROGRESS.md` (status + exact next steps),
`DECISIONS.md` (why/constraints). Trust PROGRESS.md over memory; verify with the commands below.

## What this is
Temporal-style durable workflows: event-sourced history, deterministic replay, leased at-least-once tasks with
idempotency keys, fencing tokens, PostgreSQL store, gRPC service + worker SDK, and a FoundationDB-style deterministic
simulator. Java 21, package `dev.lazarus`. Go archive (`/mnt/user-data/outputs/lazarus.tar.gz`) is reference only.

## Layout
`src/main/java/dev/lazarus/{clock,history,storage,network,workflow,engine,activity,sim,examples/paymentsaga,cli,server,sdk}`;
tests in `src/test/java/dev/lazarus/{storage,network,workflow,engine,activity,dst,e2e,server,chaos}`; `proto/lazarus.proto` → `gen/` (generated, `make proto`);
`scripts/setup-dev-env.sh`, `scripts/checkpoint.sh`, `scripts/toxiproxy.sh`.

## Commands (run from the project root)
- Setup tools (apt + builds the gRPC protoc plugin + PostgreSQL): `sh scripts/setup-dev-env.sh`
- PostgreSQL (start INSIDE the same shell command; it stops between commands): `pg_ctlcluster 16 main start; sleep 3`
- `export LAZARUS_PG_URL='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'` (unset ⇒ PG tests skip)
- Build: `make compile` · tests: `make test` (~1–2 min with PG) · one class: `make test-one SELECT="--select-class=dev.lazarus.e2e.E2ETest"` (don't use `--select-method`)
- Simulation: `make sim` (2000 seeds) · `make verify` (determinism) · `make simrun ARGS="--seed=7"` / `ARGS="--inject-bug --seeds=5"`
- `make demo` · `make server ARGS="..."` (see README). Regenerate stubs: `make proto`.
- Network fault tests: run `sh scripts/toxiproxy.sh &` and set `LAZARUS_TOXIPROXY_URL=http://127.0.0.1:8474` (else skipped).

## Conventions
- Workflow code is deterministic: only `WorkflowContext` for time/randomness/IO/concurrency; no `Instant.now()`, `Random`, threads.
- Never swallow `NonDeterminismError`/`Dispatcher.Killed` (they are `Error`s on purpose). Never persist non-determinism as a failure.
- **Persist then act; ack only after durable persist.** `ActivityWorker` never acks. Treat `StoreException.Unavailable` as "may have committed": re-read history.
- Storage check order is contract: fence → shard → version → closed → validity. New stores must pass `StoreContract` (and be added to the differential test).
- Always `Execution.close()` abandoned executions. Build a FRESH `SimConfig`/registry per simulator run.
- Iterate sorted collections in simulator code (no HashMap order dependence); all randomness from the run's single seeded RNG.
- Comments explain *why* (see existing style); small focused files; JUnit 5 tests, mutation-check new safety tests.

## Restrictions / gotchas
- Dev sandbox has no Maven Central/Docker/Go proxy; sandbox state can reset at any time → **start every command with** `cd /home/claude/lazarus-java 2>/dev/null || { echo RESET; exit 9; }`.
- `sh` is dash: no `{a,b}` brace expansion, no `time`. Never filter build output so errors are hidden.
- Checkpoint AFTER writing files (`MIN_FILES=110 sh scripts/checkpoint.sh`); it writes timestamped tarballs to `/mnt/user-data/outputs`. Never overwrite a good checkpoint.
- Don't modify tests to hide failures.
