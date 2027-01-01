# Prompt for a new chat (paste this, attach the newest lazarus-java-wip-*.tar.gz)

Continue building my project, Lazarus: a Temporal-style durable workflow engine in Java 21. The attached
tarball is the whole project. If you do NOT see the attachment, stop and ask for it; do not rebuild it.

First steps:
1. tar -xzf lazarus-java-wip-*.tar.gz && cd lazarus-java
2. Read CLAUDE.md, PROGRESS.md, DECISIONS.md, ARCHITECTURE.md, README.md.
3. sh scripts/setup-dev-env.sh   (root, Ubuntu 24.04)
4. Run the suite and report BEFORE changing code:
   pg_ctlcluster 16 main start; sleep 3
   export LAZARUS_PG_URL='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'
   make test                      (expect 134 pass, 7 network tests skipped)
   sh scripts/toxiproxy.sh & sleep 3
   LAZARUS_TOXIPROXY_URL=http://127.0.0.1:8474 make test-one SELECT="--select-package=dev.lazarus.chaos"   (7 pass)
   Run these as separate commands: together they exceed the 300 s command limit.

Where things stand: poison bug fixed; ServerMain, Demo, README, pom, CI, persisted attempt counts,
Prometheus metrics, network fault tests, TLS + shared token and fixed-assignment sharding are done.
Both CI jobs passed on the version BEFORE TLS and sharding; those two have never run in CI.

Open: run CI on the current code. kind/Kubernetes needs Docker (not in the sandbox). OpenTelemetry has no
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
