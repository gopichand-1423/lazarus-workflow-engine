**Hardening Step 2B is implemented.** Activity publication uses keyed queue membership, and sweeps read unresolved activities in bounded 256-row pages. Both stores maintain the pending index alongside history updates; PostgreSQL migration backfills existing open histories. Histories and DST event serialization are unchanged. See [PROGRESS.md](/workspaces/lazarus-workflow-engine/PROGRESS.md:3).

Timing coverage now uses a latch for restart coordination, checks each retry backoff interval, and replaces the fixed sweep sleep with repeated long polls. `E2ETest` passed **7/7 in three repeated runs**; `LazarusServerTest` passed **18/18**. The 600-activity pagination regression passed, and mutation of completion cleanup was caught and reverted.

The final requested Maven command, `mvn -o -Dmaven.repo.local=/tmp/lazarus-m2 test`, passed: **148 tests, 0 failures, 0 errors, 38 skipped**. The skips are PostgreSQL and Toxiproxy tests because those services and environment variables are unavailable here. `git diff --check` is clean; the diff is **12 files changed, 218 insertions, 41 deletions**.

I couldn’t create the AGENTS.md checkpoint: its script targets the absent `/home/claude/lazarus-java` and `/mnt/user-data/outputs` paths, outside this workspace.
