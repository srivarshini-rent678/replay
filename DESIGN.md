# Design

How Replay keeps a run correct when workers die. The code is in
`internal/store`, `internal/queue`, `internal/worker`, `internal/outbox` and
`sdk/workflow`. The schema is in `migrations/`.

## History

`history_events` is a run's append-only journal. A row is `(run_id, seq,
step_id, kind, payload, created_at)`. `seq` numbers a run's events from 1,
and each event takes the run's highest `seq` + 1. `step_id` is empty for
events about the whole run. `payload` is `json`, not `jsonb`, so replay gets
back the exact bytes it saved.

| Kind | Written when | Payload |
|---|---|---|
| `lease.acquired` | a worker claims the run | worker ID, fencing token |
| `step.completed` | a step's result is saved (also a sleep that fired, a signal received) | the result |
| `step.replayed` | a step returned its saved result instead of running | — |
| `step.failed` | a step returned an error or panicked | error, stack |
| `llm.called` | an LLM step is about to call the model | — |
| `llm.replied` | the model replied, before the reply is checked | tokens |
| `run.waiting` | the run is suspended on a timer or a signal | step ID, due time or signal |
| `workflow.failed` | the workflow function returned an error or panicked | error, stack |

A unique index allows one `step.completed` per step and one `workflow.failed`
per run. The other kinds repeat: a run is leased and replayed many times, and
a step can fail or call the model more than once. The run's status and output
are kept in `workflow_runs`. The events between one `lease.acquired` and the
next were all written under that lease.

## Leases and fencing

Each run has one row in `tasks`, with a status: `pending`, `leased`, `waiting`
or `done`. It also holds the lease's owner, its expiry and a fencing token.

- **Claim.** A worker claims the pending task that has been due longest, with
  `SELECT … FOR UPDATE SKIP LOCKED`, so concurrent workers pick different
  tasks. The claim sets the lease to expire at `now() + lease` and adds 1 to
  the fencing token. In the same transaction it writes `lease.acquired`.
- **Heartbeat.** While the run executes, the worker extends the lease every
  third of a lease. If an extension fails because the lease is gone, the
  worker stops the run.
- **Fence.** Every history write starts its transaction with an `UPDATE tasks`
  that matches only `fencing_token = <mine> AND status = 'leased' AND
  lease_expires_at > now()`. If no row matches, the transaction rolls back
  with `ErrLeaseLost`. A worker that froze past its lease and wakes up can
  therefore write nothing. The update also locks the task row until the
  transaction commits, so no one can claim the task in the middle of a write.
- **Reap.** Every worker returns tasks with expired leases to `pending` every
  third of a lease. The next claim gets a higher token.

All lease times come from the database clock (`now()`), never from a worker's
clock, so clock skew between workers cannot extend or cut a lease.

Each state change is one transaction: the fence, the history event, any
change to the task, timers or signals, and the outbox event.

## Replay

The SDK numbers a run's step calls in order. A step's ID is its name and its
call number, such as `llm_pick_vendor#2`. When a worker executes a run, it
loads every `step.completed` result by step ID, then calls the workflow
function from the start:

- A step whose ID has a saved result returns that result at once and writes
  `step.replayed`. Its function does not run.
- The first step without a result runs. Its result is encoded, saved
  (`step.completed`), then decoded, so the workflow sees the same value now as
  it would on replay.
- Steps finish in order, and a step ID ends with its call number, so the
  history holds the steps numbered 1 to N. Call k must be the step that
  history has at k. If it is not, or the workflow returns before its Nth
  call, the code has changed or is not deterministic. The run fails at once,
  without a retry: `workflow.failed` with `non-determinism detected: expected
  <history step>, got <code step>`. Retrying would meet the same mismatch.

Each workflow in a worker's registry has a version, 1 by default, and the API
stores it on every new run. When a worker claims a run, it compares the run's
version with its own. If they differ, it fails the run with `version mismatch:
run v<a>, worker v<b>`, before running any of it, again without a retry.

Workflow code must therefore be deterministic: the time, random numbers and
network calls belong inside steps. Each step's context carries an idempotency
key, `<run ID>:<step ID>`. It is the same on every attempt, so outside systems
can drop repeated calls.

A step that fails writes `step.failed`. The task goes back to `pending` after
a full-jitter backoff that doubles from 1 s, up to 1 minute. After 5 failed
attempts at the same step, the run fails. Saving a step's result starts the
next step's count from zero.

## Suspension

A run that sleeps or waits for a signal holds no worker.

- **Timers.** `workflow.Sleep(ctx, d)` inserts a `timers` row due at
  `now() + d`, once per step. If the row is not yet due, the step returns
  `*Waiting`. The worker then suspends the run: the task becomes `waiting`
  and `run.waiting` is written. Every worker polls for due timers and returns
  their tasks to `pending`. On the next execution the timer has fired, and the
  step completes.
- **Signals.** `POST /runs/{id}/signals/{name}` stores a `signals` row. If the
  task waits for that signal, it goes back to `pending`, in the same
  transaction. `workflow.WaitForSignal` takes the oldest signal with that name
  that no step has received, marks it with its step ID, and saves its payload
  as the step's result. A signal sent before the run gets there is kept until
  it does. Sending a signal and suspending both lock the task row, so a signal
  that arrives just as the run suspends sends the run straight back to the
  queue.

## Outbox and relay

Every state change also writes an event to `outbox`, in the same transaction:
`workflow.started`, `step.completed`, `workflow.waiting`,
`workflow.completed` and `workflow.failed`. Each event has an `event_id`.

A relay runs in every worker:

1. It takes `pg_try_advisory_xact_lock`, so only one relay publishes at a time.
2. It reads up to 100 unpublished rows in `id` order.
3. It produces them to the Redpanda topic `replay.events`, keyed by run ID.
4. It marks them published, in the same transaction as the read.

A run's events are written one after another, each behind the run's task
lock, so their ids rise in the order they happened. Kafka keeps the order of
records with the same key in a partition. So consumers see a run's events in
order. A relay that dies after producing and before marking publishes the
batch again: delivery is at least once, and consumers drop duplicates by
`event_id`. An event is published only if its state change committed.

## Token budget

`workflow.LLM` is a step that calls a language model. Before each call it
sums the tokens of the run's `llm.replied` events. If the budget is already
used, the step fails. Otherwise it writes `llm.called`, calls the model, and
writes `llm.replied` with the reply's tokens before checking the reply. The
budget is 10,000 tokens per run by default (`LLM_TOKEN_BUDGET`). Rejected
replies, and replies from attempts that a crash cut short, count too. A reply
that takes the run over its budget fails the step. A budget failure is not
retried: the run fails.
