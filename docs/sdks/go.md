# Go SDK

The Go SDK provides an idiomatic, typed client for building durable workflows
with Absurd.  It uses the standard library's `database/sql` package and is
driver-agnostic: use any Postgres `database/sql` driver (`pgx`, `pq`, etc.).

The API is intentionally Go-shaped:

- task handlers take `context.Context`
- task definitions are typed with `absurd.Task(...)`
- durable task operations are package-level helpers such as `absurd.Step()` and
  `absurd.AwaitEvent()`
- task metadata is available via `absurd.TaskFromContext()` /
  `absurd.MustTaskContext()`

## Installation

```bash
go get github.com/xocasdashdash/absurd/sdks/go/absurd@go-durable-events
```

Then import it:

```go
import "github.com/xocasdashdash/absurd/sdks/go/absurd"
```

Before using the SDK, initialize the Absurd schema in Postgres and create at
least one queue.  See **[Database Setup and Migrations](../database.md)**, the
**[Quickstart](../quickstart.md)**, and **[absurdctl](../tools/absurdctl.md)**.

## Creating a Client

### From a connection string

```go
package main

import (
    "log"
    "os"

    "github.com/xocasdashdash/absurd/sdks/go/absurd"
    _ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
    app, err := absurd.New(absurd.Options{
        DriverName:  "pgx",
        DatabaseURL: os.Getenv("ABSURD_DATABASE_URL"),
        QueueName:   "default",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer app.Close()
}
```

### From an existing `*sql.DB`

```go
package main

import (
    "database/sql"
    "log"
    "os"

    "github.com/xocasdashdash/absurd/sdks/go/absurd"
    _ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
    db, err := sql.Open("pgx", os.Getenv("PGDATABASE"))
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    app, err := absurd.New(absurd.Options{
        DB:        db,
        QueueName: "default",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer app.Close()
}
```

### Minimal

```go
app, err := absurd.New(absurd.Options{})
if err != nil {
    log.Fatal(err)
}
defer app.Close()
```

This uses:

- `Options.DriverName` (default: `"postgres"`)
- `Options.DatabaseURL`, if provided
- otherwise `ABSURD_DATABASE_URL`
- otherwise `PGDATABASE`
- otherwise `postgresql://localhost/absurd`

The default queue is `"default"`.

If you do not pass `Options.DB`, ensure the corresponding
`database/sql` Postgres driver is imported in your program.

### `Options`

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `DB` | `*sql.DB` | `nil` | Existing database handle. If set, it wins over `DatabaseURL`. |
| `DriverName` | `string` | `"postgres"` | `database/sql` driver name used with `sql.Open` when `DB` is not provided |
| `DatabaseURL` | `string` | `ABSURD_DATABASE_URL`, then `PGDATABASE`, then `postgresql://localhost/absurd` | Connection string used when `DB` is not provided |
| `QueueName` | `string` | `"default"` | Default queue for spawning and workers |
| `DefaultMaxAttempts` | `int` | `5` | Default retry limit |
| `Logger` | `Logger` | stdlib logger | Logger with a `Printf` method |
| `Hooks` | `Hooks` | zero value | Lifecycle hooks |

### Swapping PostgreSQL drivers (`pgx`, `pq`, others)

The SDK works with any Postgres driver that integrates with `database/sql`.

#### Option A: provide your own `*sql.DB` (recommended for apps with existing DB wiring)

```go
import (
    "database/sql"

    _ "github.com/jackc/pgx/v5/stdlib"
)

db, err := sql.Open("pgx", dsn)
if err != nil {
    return err
}

app, err := absurd.New(absurd.Options{
    DB:        db,
    QueueName: "default",
})
```

Swap to `lib/pq` by changing only driver import + name:

```go
import _ "github.com/lib/pq"

db, err := sql.Open("postgres", dsn)
```

#### Option B: let Absurd open the connection

```go
import _ "github.com/jackc/pgx/v5/stdlib"

app, err := absurd.New(absurd.Options{
    DriverName:  "pgx",
    DatabaseURL: dsn,
    QueueName:   "default",
})
```

For `lib/pq`, set `DriverName: "postgres"` and import `_ "github.com/lib/pq"`.

## Registering Tasks

Define a typed task with `absurd.Task(...)`, then register it with
`app.Register(...)` or `app.MustRegister(...)`.

```go
package main

import (
    "context"
    "log"

    "github.com/xocasdashdash/absurd/sdks/go/absurd"
    _ "github.com/jackc/pgx/v5/stdlib"
)

type SendEmailParams struct {
    To       string `json:"to"`
    Template string `json:"template"`
}

type SendEmailResult struct {
    Accepted []string `json:"accepted"`
    HTML     string   `json:"html"`
}

var sendEmailTask = absurd.Task(
    "send-email",
    func(
        ctx context.Context,
        params SendEmailParams,
    ) (SendEmailResult, error) {
        rendered, err := absurd.Step(
            ctx,
            "render",
            func(ctx context.Context) (string, error) {
                return "<h1>" + params.Template + "</h1>", nil
            },
        )
        if err != nil {
            return SendEmailResult{}, err
        }

        return absurd.Step(
            ctx,
            "send",
            func(ctx context.Context) (SendEmailResult, error) {
                return SendEmailResult{
                    Accepted: []string{params.To},
                    HTML:     rendered,
                }, nil
            },
        )
    },
)

func main() {
    app, err := absurd.New(absurd.Options{
        QueueName:  "default",
        DriverName: "pgx",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer app.Close()

    app.MustRegister(sendEmailTask)
}
```

### `TaskOptions`

Pass them as the optional third argument to `absurd.Task(...)`:

```go
absurd.Task(
    "send-email",
    handler,
    absurd.TaskOptions{
        QueueName:          "emails",
        DefaultMaxAttempts: 10,
        DefaultCancellation: &absurd.CancellationPolicy{
            MaxDuration: 3600,
        },
    },
)
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `QueueName` | `string` | Client queue | Queue this task belongs to |
| `DefaultMaxAttempts` | `int` | Client default | Default max attempts |
| `DefaultCancellation` | `*CancellationPolicy` | `nil` | Default cancellation policy |

### Listing registered tasks

`app.Tasks()` returns a snapshot of local registrations sorted by task name.
Each `absurd.RegisteredTask` includes the resolved queue, whether set explicitly
or inherited from the client. This does not query Postgres.

```go
for _, task := range app.Tasks() {
    fmt.Printf("%s runs on %s\n", task.Name, task.Queue)
}
```

## Spawning Tasks

```go
ctx := context.Background()

result, err := app.Spawn(
    ctx,
    "send-email",
    SendEmailParams{To: "user@example.com", Template: "welcome"},
    absurd.SpawnOptions{
        MaxAttempts: 10,
        RetryStrategy: &absurd.RetryStrategy{
            Kind:        "exponential",
            BaseSeconds: 2,
            Factor:      2,
            MaxSeconds:  300,
        },
        Headers: map[string]any{"trace_id": "..."},
        IdempotencyKey: "welcome:user-42",
    },
)
if err != nil {
    log.Fatal(err)
}

log.Printf(
    "task=%s run=%s created=%v",
    result.TaskID,
    result.RunID,
    result.Created,
)
```

If you already have a typed task definition, you can also spawn through it:

```go
result, err := sendEmailTask.Spawn(
    ctx,
    app,
    SendEmailParams{To: "user@example.com", Template: "welcome"},
)
```

Safety behavior: if the task is not registered in this process, `app.Spawn`
requires `SpawnOptions.QueueName`. This avoids silently routing unknown tasks to
the client default queue. In that unregistered case, task-level defaults from
`TaskOptions` are unavailable; retries/cancellation come from explicit spawn
options (or client defaults).

### Transactional spawning

Use `SpawnTx` to make a task spawn atomic with other database changes. It accepts
an existing `*sql.Tx`; the task only becomes visible if that transaction commits:

```go
tx, err := db.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer tx.Rollback()

if _, err := tx.ExecContext(ctx,
    `INSERT INTO orders (id, status) VALUES ($1, $2)`,
    order.ID,
    "created",
); err != nil {
    return err
}

spawned, err := app.SpawnTx(
    ctx,
    tx,
    "process-order",
    order,
    absurd.SpawnOptions{IdempotencyKey: "order:" + order.ID},
)
if err != nil {
    return err
}

if err := tx.Commit(); err != nil {
    return err
}
log.Printf("spawned task %s", spawned.TaskID)
```

The caller owns the transaction and must commit or roll it back. `SpawnTx` uses
the same task registration, defaults, options, validation, and `BeforeSpawn` hook
as `Spawn`. Typed definitions also provide `task.SpawnTx(ctx, app, tx, params)`.

`SpawnTx` accepts any `absurd.Querier` (an interface with `QueryRowContext`),
so a `*sql.Conn` works as well when you need to spawn on a specific connection.

### `SpawnOptions`

| Option | Type | Description |
|--------|------|-------------|
| `QueueName` | `string` | Target queue for unregistered tasks |
| `MaxAttempts` | `int` | Max retry attempts |
| `RetryStrategy` | `*RetryStrategy` | Backoff configuration |
| `Headers` | `map[string]any` | Metadata attached to the task |
| `Cancellation` | `*CancellationPolicy` | Auto-cancellation policy |
| `IdempotencyKey` | `string` | Dedup key |

### `SpawnResult`

| Field | Type | Description |
|-------|------|-------------|
| `TaskID` | `string` | Unique task identifier |
| `RunID` | `string` | Current run identifier |
| `Attempt` | `int` | Attempt number |
| `Created` | `bool` | `false` if an existing task was returned |

## Task Results

Queue-targeted control APIs in the Go SDK take the queue name explicitly.
Usually that means passing `app.QueueName()`.

### `app.FetchTaskResult(ctx, queueName, taskID)`

Returns a `*TaskResultSnapshot`, or `nil` if the task does not exist.

```go
snapshot, err := app.FetchTaskResult(ctx, app.QueueName(), taskID)
if err != nil {
    log.Fatal(err)
}
if snapshot != nil {
    log.Println(snapshot.State)
}
```

### `app.AwaitTaskResult(ctx, queueName, taskID, options...)`

Polls with bounded exponential backoff (50ms up to 1s) until the task reaches
a terminal state (`completed`, `failed`, `cancelled`). An unset or zero timeout
waits indefinitely, a negative timeout returns `TimeoutError` immediately, and
a positive timeout bounds the wait. Terminal cancellation, failure, and claim
expiry are returned as snapshots rather than leaving the waiter suspended.

```go
final, err := app.AwaitTaskResult(
    ctx,
    app.QueueName(),
    taskID,
    absurd.AwaitTaskResultOptions{Timeout: 30 * time.Second},
)
if err != nil {
    log.Fatal(err)
}
```

If the task does not exist, the returned error wraps `absurd.ErrTaskNotFound`.

### `TaskResultSnapshot`

| Field | Type | Description |
|-------|------|-------------|
| `State` | `TaskResultState` | Current task state |
| `Result` | `json.RawMessage` | Final result payload |
| `Failure` | `json.RawMessage` | Failure payload |

Helper methods:

- `snapshot.DecodeResult(&dst)`
- `snapshot.DecodeFailure(&dst)`
- `snapshot.IsTerminal()`

## Task Context and Durable Operations

Inside a task handler, the active task metadata lives on the `context.Context`.
Use `absurd.TaskFromContext()` or `absurd.MustTaskContext()` when you need task
IDs, headers, or cross-queue task waits.

```go
task := absurd.MustTaskContext(ctx)
log.Println(task.TaskID(), task.RunID(), task.Attempt(), task.Headers())
```

`TaskName()` and `QueueName()` are available as well.  `RunID()` and
`Attempt()` change between attempts (a retry gets a new run and an incremented
attempt, starting at `1`), so code outside of steps that branches on them
intentionally behaves differently on retries.

### `absurd.Step(ctx, name, fn)`

Run an idempotent step.  The result is checkpointed in Postgres.

```go
result, err := absurd.Step(
    ctx,
    "fetch-data",
    func(ctx context.Context) (map[string]any, error) {
        return map[string]any{"ok": true, "source": "demo"}, nil
    },
)
```

### `absurd.BeginStep(ctx, name)` + `handle.CompleteStep(ctx, value)`

Advanced form of `Step()` when you need to split checkpoint handling across
multiple calls.

```go
handle, err := absurd.BeginStep[map[string]any](ctx, "agent-turn")
if err != nil {
    return err
}

if handle.Done {
    log.Println(handle.State)
} else {
    _, err = handle.CompleteStep(ctx, map[string]any{"message": "hello"})
}
```

`handle.CheckpointName` contains the concrete checkpoint key after automatic
step numbering (`name`, `name#2`, ...).

### `absurd.SleepFor(ctx, stepName, d)` / `absurd.SleepUntil(ctx, stepName, wakeAt)`

Suspend the task for a duration or until an absolute time.

```go
if err := absurd.SleepFor(ctx, "cooldown", time.Hour); err != nil {
    return err
}

if err := absurd.SleepUntil(
    ctx,
    "deadline",
    time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC),
); err != nil {
    return err
}
```

### `absurd.AwaitEvent(ctx, eventName, options...)`

Suspend until a named event is emitted and return its payload without holding a
worker slot. JSON `null` is returned as a payload and is distinct from
`TimeoutError`. Resolution is durable across replay and retry. An unset or zero
`Timeout` waits indefinitely, a negative duration times out immediately, and a
positive duration is rounded up to whole seconds.

```go
type ShipmentEvent struct {
    TrackingNumber string `json:"tracking_number"`
}

shipment, err := absurd.AwaitEvent[ShipmentEvent](
    ctx,
    "order.shipped",
    absurd.AwaitEventOptions{Timeout: 24 * time.Hour},
)
if err != nil {
    return err
}
log.Println(shipment.TrackingNumber)
```

### `absurd.SpawnChild` and `absurd.AwaitChild`

Inside a task, give each logical child a stable step name. Register the child
on the same queue as its parent. A retry or replay of the same step returns
the original child ID, even after the child has been cleaned up.

```go
child, err := absurd.SpawnChild(ctx, "generate-report", "report", params)
if err != nil {
    return nil, err
}
outcome, err := absurd.AwaitChild(ctx, child.TaskID)
if err != nil {
    return nil, err // propagate suspension to the worker
}
if outcome.State != absurd.TaskCompleted {
    return nil, fmt.Errorf("report %s: %s", outcome.State, outcome.Failure)
}
return outcome.Result, nil
```

Await releases the worker slot. A child can finish before the parent waits.
A single worker can run both tasks if admission rules allow the child to run.
For parallelism, spawn all children with distinct steps before awaiting them.
Do not pass an idempotency key. A repeated step identifies the original spawn
even if parameters change.

Completion, exhausted retries and cancellation publish a snapshot and wake
the registered parent in the terminal transaction. A manual retry cannot
rewrite that snapshot. Cancelling a parent leaves children independent.
Only the parent can join its children. The parent owns snapshot retention.
Apply the schema migration before deploying the new Go SDK.

### `task.AwaitTaskResult(ctx, queueName, taskID, options...)`

Durably wait for another task's terminal result from inside a task handler.
This must target a **different queue** than the current task's queue.

```go
child, err := app.Spawn(
    ctx,
    "child-task",
    map[string]any{},
    absurd.SpawnOptions{QueueName: "child-workers"},
)
if err != nil {
    return err
}

task := absurd.MustTaskContext(ctx)
childResult, err := task.AwaitTaskResult(
    ctx,
    "child-workers",
    child.TaskID,
    absurd.AwaitTaskResultOptions{Timeout: time.Minute},
)
if err != nil {
    return err
}
log.Println(childResult.State)
```

### `absurd.Heartbeat(ctx, d)`

Extend the current run lease.

```go
if err := absurd.Heartbeat(ctx, 5*time.Minute); err != nil {
    return err
}
```

### `absurd.EmitEvent(ctx, eventName, payload)`

Emit an event on the current task's queue.

```go
if err := absurd.EmitEvent(
    ctx,
    "order.completed",
    map[string]any{"order_id": "42"},
); err != nil {
    return err
}
```

## Stable workflow IDs

Use a queue-scoped ID to address a root task across attempts. For example,
a webhook handler can atomically find or start a subscription and send it
a deduplicated message.

```go
result, err := app.Spawn(ctx, "subscription", params, absurd.SpawnOptions{
    QueueName: app.QueueName(),
    WorkflowID: "subscription-123",
    StartMessage: &absurd.WorkflowMessage{ID: "event-42", Payload: event},
})
```

Omit StartMessage for a plain start. Concurrent starts resolve to the same
task. The first successful start fixes the parameters, headers and options.
A different task name or workflow header fails. SpawnResult.Created refers
to task creation only. Reuse the same message ID and JSON on retries.
SpawnTx also supports these options. In SQL use `absurd.start_workflow`.

Use `app.LookupWorkflow(ctx, queue, id)` for the latest run and task state
and `app.SendWorkflowMessage(ctx, queue, id, messageID, payload)` for delivery
without creating a task. Inside the handler, `absurd.MustTaskContext(ctx).WorkflowID()`
returns the ID or an empty string for anonymous tasks.

IDs are case-sensitive, nonblank and at most 512 bytes. An empty Go ID
selects anonymous spawning. Named starts cannot combine an idempotency key
or child spawn. Retrying in place preserves the ID. Retrying as a new task
is rejected. A terminal task remains discoverable and rejects new messages.
After task cleanup, lookup returns sql.ErrNoRows and the ID stays reserved
until queue deletion. Use an opaque new ID for a new business lifecycle.

Apply the coordinated migration and upgrade workers before named starts.
There is no backfill or continuation handoff in this version.

## Task inboxes

For a sequence of messages to one task, send each with a producer-assigned
ID. Keep that ID stable across retries, including ambiguous network failures.

```go
receipt, err := app.SendMessage(ctx, app.QueueName(), taskID, "shipment-42",
    map[string]string{"status": "shipped"})
```

The receipt has a one-based `Sequence` and a `Created` flag. PostgreSQL
serializes concurrent senders on the active run. The sequence reflects
that order, independent of client clocks. Reusing an ID with equal JSONB
returns the original sequence. Conflicting data fails. The ID is scoped to
the queue and task. New messages require an active target. A send racing
an attempt change may get SQLSTATE 40001. Retry that transaction with the
same ID. A successful send confirms storage only. A task may finish with
unread mail.

Inside the task handler, use a unique deterministic step name per receive.

```go
message, err := absurd.ReceiveMessage(ctx, "shipment-update-1")
if err != nil {
    return nil, err
}
return message.Payload, nil
```

Each task has one FIFO stream. Receiving suspends indefinitely when empty.
A send wakes only an inbox waiter. Each receive binds one envelope
(`ID`, `Sequence`, raw JSON `Payload`) to its step. Recurring calls with
the same step return that envelope, including after a retry or crash.
Keep external effects idempotent. Binding a message does not commit an
external effect. IDs and step names must be nonblank and at most 512 bytes.
SQL NULL is rejected. JSON null is a valid payload.

Apply the SQL migration before starting these workers. Inbox rows are
created lazily. Task cleanup or queue deletion removes the cursor,
deduplication keys and retained messages. The Go worker preloads consumed
envelopes on replay. Bound message sizes and workflow length accordingly.

## Events

Emit events from outside a task handler:

```go
err := app.EmitEvent(
    context.Background(),
    app.QueueName(),
    "order.shipped",
    map[string]any{"tracking_number": "XYZ"},
)
```

## Cancellation

```go
err := app.CancelTask(ctx, app.QueueName(), taskID)
```

Running tasks notice cancellation at the next durable operation such as a
checkpoint write, event wait, or heartbeat.

## Retrying Failed Tasks

```go
result, err := app.RetryTask(
    ctx,
    app.QueueName(),
    taskID,
    absurd.RetryTaskOptions{
        MaxAttempts: 5,
        SpawnNew:    true,
    },
)
```

## Queue Management

```go
// Default storage mode is unpartitioned.
if err := app.CreateQueue(ctx, "emails"); err != nil {
    log.Fatal(err)
}

// Create a partitioned queue.
if err := app.CreateQueue(ctx, "emails-part", absurd.CreateQueueOptions{
    StorageMode: absurd.QueueStoragePartitioned,
}); err != nil {
    log.Fatal(err)
}

// Configure policy at creation time.
ttl := "90 days"
limit := 2000
if err := app.CreateQueue(ctx, "retained", absurd.CreateQueueOptions{
    StorageMode: absurd.QueueStoragePartitioned,
    QueuePolicyOptions: absurd.QueuePolicyOptions{
        CleanupTTL:         ttl,
        CleanupLimit:       &limit,
        PartitionLookahead: "42 days",
        PartitionLookback:  "2 days",
        DetachMode:         absurd.QueueDetachEmpty,
        DetachMinAge:       "30 days",
    },
}); err != nil {
    log.Fatal(err)
}

// Update/read policy later.
newTTL := "60 days"
if err := app.SetQueuePolicy(ctx, "retained", absurd.QueuePolicyOptions{
    CleanupTTL: newTTL,
}); err != nil {
    log.Fatal(err)
}
policy, err := app.GetQueuePolicy(ctx, "retained")

if err := app.DropQueue(ctx, "emails"); err != nil {
    log.Fatal(err)
}
queues, err := app.ListQueues(ctx)
```

## Running Workers

### Continuous worker

```go
workerCtx, cancel := context.WithCancel(context.Background())
defer cancel()

if err := app.RunWorker(workerCtx, absurd.WorkerOptions{
    WorkerID:     "web-1",
    ClaimTimeout: 2 * time.Minute,
    Concurrency:  4,
    BatchSize:    4,
    PollInterval: 250 * time.Millisecond,
    OnError: func(err error) {
        log.Printf("worker error: %v", err)
    },
}); err != nil && !errors.Is(err, context.Canceled) {
    log.Fatal(err)
}
```

Graceful shutdown is controlled by canceling the context you passed to
`RunWorker()`.

### Single-batch processing

```go
err := app.WorkBatch(ctx, absurd.WorkBatchOptions{
    WorkerID:     "cron-1",
    ClaimTimeout: 2 * time.Minute,
    BatchSize:    10,
})
```

## Hooks

### `BeforeSpawn`

Called before every `Spawn()`.  Use it to inject headers or modify options.

```go
app, err := absurd.New(absurd.Options{
    Hooks: absurd.Hooks{
        BeforeSpawn: func(
            taskName string,
            params any,
            options absurd.SpawnOptions,
        ) (absurd.SpawnOptions, error) {
            if options.Headers == nil {
                options.Headers = map[string]any{}
            }
            options.Headers["trace_id"] = "trace-123"
            return options, nil
        },
    },
})
```

### `WrapTaskExecution`

Wrap task execution for tracing, logging, or context propagation.

```go
app, err := absurd.New(absurd.Options{
    Hooks: absurd.Hooks{
        WrapTaskExecution: func(
            task *absurd.TaskContext,
            execute func() (any, error),
        ) (any, error) {
            traceID := task.Headers()["trace_id"]
            log.Printf("starting task %s trace=%v", task.TaskID(), traceID)
            return execute()
        },
    },
})
```

## Error Types

| Error | Description |
|-------|-------------|
| `absurd.ErrNoTaskContext` | No active task context in the provided `context.Context` |
| `absurd.ErrLostClaim` | The worker no longer owns the run. Stop processing this claim. |
| `absurd.ErrTaskNotFound` | Task result lookup could not find the task |
| `*absurd.TimeoutError` | Returned by `AwaitEvent()` / `AwaitTaskResult()` on timeout |

`TimeoutError` also implements `Timeout() bool`.

## Closing

```go
defer app.Close()
```

If the client opened its own database handle, `Close()` also closes it.

## Retry Strategies

| Field | Type | Description |
|-------|------|-------------|
| `Kind` | `string` | `"fixed"`, `"exponential"`, or `"none"` |
| `BaseSeconds` | `float64` | Base delay |
| `Factor` | `float64` | Exponential multiplier |
| `MaxSeconds` | `float64` | Maximum retry delay |

```go
&absurd.RetryStrategy{
    Kind:        "exponential",
    BaseSeconds: 1,
    Factor:      2,
    MaxSeconds:  300,
}
```

## Cancellation Policies

| Field | Type | Description |
|-------|------|-------------|
| `MaxDuration` | `int64` | Cancel task after N seconds total lifetime |
| `MaxDelay` | `int64` | Cancel task if no checkpoint is written for N seconds |
