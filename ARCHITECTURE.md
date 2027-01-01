# Lazarus — Architecture (Java, package `dev.lazarus`)

```
 client ──Frontend gRPC──▶ ┌──────────────┐ ◀──WorkerService── WorkflowWorker (replays history locally,
                           │ LazarusServer│                    returns NEW events only)
                           │  fencing ✔   │ ◀──WorkerService── ActivityRunner (runs activities, heartbeats)
                           └──────┬───────┘
                 history + fence  │  leased task queues (in-memory, rebuilt from history on start)
                           ┌──────▼───────┐
                           │ Store (iface)│ = MemoryStore (simulator, tests) | PostgresStore (production)
                           └──────────────┘
```
The **server never runs workflow code**. Workers receive full history, replay via `Execution`, and send back
only new events; the server appends them under its fencing token with optimistic concurrency
(`expected_version`). Activity results and timer fires are recorded **by the server** as plain events, then a
workflow task is queued; the worker's replay delivers them in recorded order.

## Components (54 main source files)
| Package | Files | Responsibility |
|---|---|---|
| `clock` | Clock, RealClock, VirtualClock | time seam; virtual clock only moves via `advanceTo` |
| `history` | Event (record + factories), EventType, EventCodec | immutable events; canonical JSON (bytes base64, ISO-8601 nanos) |
| `storage` | Store, StoreException(+subtypes), StoreFaults, StoreTestHooks, MemoryStore, PostgresStore | durable history + fencing contract; test hooks inject bugs |
| `network` | TaskQueue, Task, QueueFaults, LeaseExpiredException, MemoryQueue | leased at-least-once queue; `nackAfter` = backoff |
| `workflow` | WorkflowFn, WorkflowContext, Future, Selector, CommandSink, ActivityOptions, ActivityFailure, Coroutine, Dispatcher | SDK + deterministic coroutine scheduler |
| `engine` | Execution, NonDeterminismError | replay core (`CommandSink` impl) |
| `activity` | ActivityFn, ActivityContext, ActivityRegistry, TaskPayload, ActivityWorker | activity SDK; driver-level poll/execute (never acks) |
| `sim` | Simulator, SimConfig, SimResult, Invariant(s), SeededFaults, FaultStore | DST harness |
| `examples.paymentsaga` | PaymentSaga, SimOptions | demo workflow + simulation profile |
| `cli` | SimRun, ServerMain, Demo | sweep / replay / determinism-verify; run a server; takeover demo |
| `server` | LazarusServer | both gRPC services + timers + recovery |
| `sdk` | LazarusClient, WorkflowWorker, ActivityRunner | worker SDK |

## Event model & replay (`history`, `engine`)
Events: WorkflowStarted/Completed/Failed, ActivityScheduled/Completed/Failed, TimerStarted/Fired/Cancelled,
SideEffectRecorded. **Decision events** (workflow-originated: started, scheduled, timer started/cancelled,
side effect, terminal) are matched against replay in order; **completion events** (activity completed/failed,
timer fired) are delivered one at a time via `replayQueue`, draining the workflow after each.
Each decision stores an **epoch** = number of completions preceding it; replay must re-issue it in the same epoch.
Non-determinism ⇒ `NonDeterminismError` (an `Error`) ⇒ `Execution.isNonDeterministic()`; never persisted.
`now()` is implemented via `sideEffect`. `Execution.close()` must be called on abandoned executions.

## Deterministic dispatcher (`workflow`)
One virtual thread per coroutine, handed control with semaphore pairs (`resume` per coroutine, `back` per
dispatcher); `drain()` resumes in creation order until all are blocked. `close()` sets `killed` and resumes each
parked coroutine, which throws `Dispatcher.Killed` (an `Error`) so no further workflow code runs. A child
exception fails the workflow. `Dispatcher.liveCoroutineThreads()` is a leak diagnostic.

## Storage contract (`Store`)
`acquireFence(shard, owner)` (strictly increasing), `currentFence`, `appendEvents(shard, fence, wfId, expectedVersion, events)`,
`getHistory`, `listOpenWorkflowIds(shard)`. **Check order (part of the contract):** fence → shard → version →
closed → event validity. Errors: StaleFence, VersionConflict, NotFound, InvalidEvents, WorkflowClosed,
ShardMismatch, Unavailable (outcome possibly unknown — a failed append may have committed).

## PostgreSQL schema (`PostgresStore.SCHEMA`, applied by `migrate()`)
```
shards    (shard_id int PK, epoch bigint >0, owner text)          -- epoch IS the fencing token
workflows (workflow_id text PK, shard_id int, version bigint>=0, closed bool)
            + partial index workflows_open_by_shard (shard_id, workflow_id) WHERE NOT closed
events    (workflow_id text, event_id bigint>0, event_type text, data jsonb, PK(workflow_id,event_id))
            PARTITION BY HASH (workflow_id): events_p00..p15 (MODULUS 16)
```
`appendEvents` = one tx: `SELECT epoch FROM shards … FOR SHARE` (blocks a concurrent takeover; reject if
`fence < epoch`) → `SELECT … FROM workflows … FOR UPDATE` (serialises appenders; exact version check) →
insert events, bump version/closed. `acquireFence` = upsert incrementing `epoch`. Small hand-rolled connection pool.
Relationships: events.workflow_id → workflows.workflow_id (logical; no FK); workflows.shard_id → shards.shard_id (logical).

## API (`proto/lazarus.proto`, package `lazarus.v1`, Java package `dev.lazarus.api`)
**Frontend**: `StartWorkflow` (ALREADY_EXISTS on duplicate id), `DescribeWorkflow` (RUNNING/COMPLETED/FAILED + result/failure),
`GetHistory`. **WorkerService**: `PollWorkflowTask`/`RespondWorkflowTask` (ABORTED on stale `expected_version`),
`PollActivityTask`, `RespondActivityCompleted`, `RespondActivityFailed`, `RecordActivityHeartbeat`.
Polls are long polls (`has_task=false` on timeout). Events travel as `{event_id, type, json}`.
Status mapping: StaleFence/WorkflowClosed→FAILED_PRECONDITION, VersionConflict→ABORTED, NotFound→NOT_FOUND,
InvalidEvents→INVALID_ARGUMENT, other store errors→UNAVAILABLE.

## Data flows
- **Start**: Frontend appends WorkflowStarted(v0) → enqueue workflow task.
- **Workflow task**: server loads history → worker replays → responds with new events → server appends
  (expected_version = history length), acks task, enqueues one activity task per ActivityScheduled. Version conflict ⇒ nack ⇒ replay again.
- **Activity**: runner executes → `RespondActivityCompleted/Failed` → server `recordActivityOutcome` (idempotent; re-reads
  history, loops 5× through conflicts/ambiguous commits) → ack → enqueue workflow task. Failures retry with exponential
  backoff (`retryBackoff << min(n-1,6)`) until `maxAttempts` (event's value, else server default 3).
- **Poison pill**: on poll, if `deliveryCount > limit`, server records terminal "activity attempts exhausted" instead of dispatching.
- **Timers**: background loop scans open workflows for TimerStarted without Fired/Cancelled whose `fireTime <= now`, appends TimerFired.
- **Recovery/failover**: `new LazarusServer` acquires a higher fence, re-queues workflow tasks and unresolved activities for all open
  workflows; a periodic sweep re-queues unresolved activities that have no queue entry (`enqueueIfAbsent`). Lease tokens are prefixed with the fence. Activity attempts are counted in the store (`activity_attempts`) before hand-out. `server/Metrics` counts confirmed appends for Prometheus. A server whose append hits StaleFence marks itself stale and refuses work.

## Simulator (`sim`)
Single thread of control, `VirtualClock`, **one seeded `java.util.Random`** for all faults. Tick loop picks an acting engine
(3 engines A/B/C each with own fence; zombies keep acting until a write is rejected), then one of: advance a workflow (45%),
serve an activity task (40%), fire next timer (8%; leaps virtual time only 25% of the time unless due), pass time + sweep (7%).
Every tick rebuilds `Execution` from stored history. Faults: store Unavailable, ambiguous commit, dropped/duplicated enqueue,
worker crash after running body, failover. `FaultStore` applies the same faults around any Store (e.g. Postgres) drawing from
the RNG at the same points as `MemoryStore`'s internal injector ⇒ a seed must be **byte-identical** on both stores (differential test).
Stops at first hard violation (accepted stale-fence write). `Simulator.verifyDeterminism` runs a config twice and compares histories.

## Shards
A workflow's shard is `Sharding.of(id, count)`. A server holds one fencing token per shard it serves and
recovers only those. `sdk/ShardRouter` routes clients; workers run against every server.
