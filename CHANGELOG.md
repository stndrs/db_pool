# Changelog

## 4.0.0

### Breaking changes

- Removed `on_idle` and `on_active`. Connection lifecycle work previously done
  in these callbacks must be handled by callers.
- Removed `error_to_string` and built-in logging. The `logging` dependency is no
  longer required.
- Initial connection failures now return
  `InitFailed("(db_pool) Failed to open pool connections")`. The original typed
  error is reported separately through `OpenFailed`.
- Runtime `on_close` callbacks run in separate worker processes. Connections
  being closed retain their capacity slots until their workers report or exit,
  so replacements wait for close completion.

### New features

- Added `on_event` with `OpenFailed(PoolError(err))`,
  `CloseFailed(PoolError(err))`, `CloseWorkerFailed(process.ExitReason)`,
  `DrainTimedOut(unconfirmed_closes: Int)`, `Exiting(process.ExitReason)`, and
  `UnexpectedCheckin`. The handler runs synchronously where invoked and should
  return promptly; the default handler does nothing.
- Shutdown drains outstanding opens and closes within the supplied timeout.
  Negative timeouts are treated as zero. `Ok(Nil)` means shutdown finished,
  even if close workers are still running; `DrainTimedOut` reports the number
  of closes still unconfirmed. Outstanding opens alone do not emit this event.
- Exit-triggered draining is limited to five seconds. Supervisor shutdown
  allows at least six seconds, including one second of grace beyond the drain
  deadline, while preserving the configured initialization timeout.

### Fixes and internal changes

- Startup failure closes each previously opened connection once, including
  when several opens succeeded before the failure.
- Openers monitor the pool and wait for acknowledgement. Successful opens that
  the pool never accepts are closed if the pool exits. Internal messages target
  the original pool process so late workers cannot send results to a restarted
  pool with the same name.
- Closer crashes release their tracked slots and cannot wedge shutdown. A
  callback error or worker crash does not confirm that the resource was closed.
- Close completion is accounted for once. Successful opens received during
  draining or from unexpected openers retain close tracking and balanced
  capacity accounting.
- Each lease uses a dedicated reference to distinguish its deadline messages
  from those of later checkouts. Reentrant checkouts retain the original lease
  identity and deadline.

## 3.1.0

### Bug fixes

- Connections opened at startup are closed if a later open fails.
- A check-in that arrives while draining no longer closes the connection again.
- Failed `on_close` results are logged.
- The checkout timeout timer has a minimum remaining delay of 1 ms.
- A check-in for a connection the caller no longer holds is logged and ignored.

### New features

- Added `max_idle_connections`. `size` becomes the ceiling for open connections.
- Added `max_idle_time`. Closes connections idle longer than the given
  milliseconds.
- Added `discard`. Releases a checked-out connection without returning it for
  reuse.
- Shutdown and pool exit wait for in-flight opens and close the connections that
  arrive.

### Deprecations

- `on_idle` and `on_active`, and `error_to_string` need to be handled by callers
  in the next major version.

## 3.0.0

### Bug fixes

- Fixed a crash under load where two callers enqueued within the same
  nanosecond tick could collide on the queue's timestamp key, causing
  `queue.push` to fail and taking down the entire pool actor (every active
  connection and every waiter). The internal queue now uses a strictly-unique
  key, and the enqueue path no longer asserts on `queue.push`. CoDel delay
  measurements use a real monotonic timestamp stored per waiter rather than the
  queue key.

### Breaking changes

- Removed the `caller` parameter from `checkout` and `checkin`. The caller is
  now always derived from `process.self()`. Update calls from
  `checkout(pool, caller, timeout, deadline)` to
  `checkout(pool, timeout, deadline)`, and from `checkin(pool, conn, caller)`
  to `checkin(pool, conn)`.
- Added `error_to_string`, a `Pool` builder function that maps errors to
  strings. This allows `db_pool` to log and return clearer error strings for
  the generic component of `PoolError` provided by callers.

### Internal

- Guard reconnect against `max_size` so pool capacity is always enforced.
- Treat a supervisor `shutdown` exit reason as a clean stop.
- Clamp pool size, interval, timeout and deadline to safe ranges.
- Read the real clock in the CoDel poll and fix interval boundary drift.
- Track checkout depth so nested checkins don't release a connection early.
- Route the mismatched-checkin warning through `logging` instead of stderr.
- Updated dependencies.

## 2.0.1

- Updated `rasa` and `gleam_stdlib`

## 2.0.0

### New features

- Added CoDel queue management algorithm with configurable
  `queue_target` and `queue_interval`. Sheds load under sustained
  overload by returning `ConnectionUnavailable`
- Added checkout deadlines. The pool closes connections held past
  their deadline
- Added `with_connection`, a convenience function that checks out a connection,
  runs a callback, and automatically checks it back in
- Added `on_idle` callback, invoked on every checkin and once per connection at
  pool startup
- Added `on_active` callback, invoked on every checkout
- Added re-entrant checkout. A process that already holds a connection
  receives the same one.
- Added `supervised`, a convenience function that creates a
  `ChildSpecification` for adding the pool to a supervision tree

### Breaking changes

- Removed `on_interval`. Use `on_idle` and `on_active` instead
- Removed the `interval` configuration function. The poll interval is now
  managed internally
- Changed the `checkout` signature to require a `deadline` parameter
- Changed `start` to return `actor.Started(Subject(...))`
- Added `ConnectionUnavailable` variant to `PoolError`

### Bug fixes

- Fixed shutdown and exit to drain waiting callers with `ConnectionUnavailable`
  instead of leaving them blocked forever
- Fixed shutdown and exit to close active (checked-out) connections, cancel
  their deadline timers, and remove their monitors
- Fixed checkin to no longer crash on a mismatched connection. Logs a warning
  to stderr instead

### Internal

- Replaced internal queue implementation with
  [`rasa/queue`](https://hexdocs.pm/rasa/)
- Upgraded queue counter from millisecond to microsecond resolution to prevent
  key collisions under contention
