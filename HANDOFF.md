# Prompt for a new chat (paste this, attach the newest lazarus-java-wip-*.tar.gz)

Continue building my project, Lazarus: a Temporal-style durable workflow engine in Java 21. The attached
tarball is the whole project. If you do NOT see the attachment, stop and ask for it; do not rebuild it.

First steps:
1. tar -xzf lazarus-java-wip-*.tar.gz && cd lazarus-java
2. Read CLAUDE.md, PROGRESS.md, DECISIONS.md, ARCHITECTURE.md, README.md.
3. Use Maven with Java 21 or newer (the POM compiles with `--release 21`). For local tests, ensure PostgreSQL 16 has `track_commit_timestamp=on` and start Toxiproxy.
4. Run the suite and report BEFORE changing code:
   pg_ctlcluster 16 main start; sleep 3
   export LAZARUS_PG_URL='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'
   sh scripts/toxiproxy.sh & sleep 3
   export LAZARUS_TOXIPROXY_URL='http://127.0.0.1:8474'
   mvn -B verify                 (latest verified result: 141 pass, 0 failures, 0 skipped)
   The Maven job in `.github/workflows/ci.yml` provisions both services and runs this suite.

Where things stand: poison bug fixed; ServerMain, Demo, README, pom, CI, persisted attempt counts,
Prometheus metrics, network fault tests, TLS + shared token, fixed-assignment sharding, and Hardening Steps
2A and 2B are done. Step 2B adds indexed bounded unresolved-activity pages and queue membership lookup,
plus latch-based restart coordination. The current offline Maven run passed 148 tests with 0 failures and
0 errors; 38 PostgreSQL/Toxiproxy tests skipped because those services were not configured in this workspace.
Three repeated E2E runs each passed 7/7.

Open: observe the updated CI workflow on the current code. kind/Kubernetes needs Docker (not in the sandbox). OpenTelemetry has no
distro package. Ask me before starting new roadmap work, with options.

Rules:
- Never claim something works unless you ran it. Don't filter away errors.
- Workflow code stays deterministic. Persist before acting; ack only after durable persist.
- StoreException.Unavailable means the write MAY have committed: re-read history.
- Mutation-check new safety tests, and confirm the mutation applied and was reverted.
- Sandbox: start commands with `cd <project> || exit`; state outside /mnt/user-data/outputs can be wiped;
  PostgreSQL may stop between commands; sh is dash; `pkill -f` can kill your own shell; in a `kill -9`
  test run java directly, not through a shell function.
- Checkpoint with scripts/checkpoint.sh (MIN_FILES=110) after writing files. Be concise.
