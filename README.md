# db_pool

[![Package Version](https://img.shields.io/hexpm/v/db_pool)](https://hex.pm/packages/db_pool)
[![Hex Docs](https://img.shields.io/badge/hex-docs-ffaff3)](https://hexdocs.pm/db_pool/)

A database connection pool for Gleam on Erlang/OTP.

The pool eagerly opens connections at startup. Connections are associated with the `Pid` of the caller that checks them out. Reentrant checkouts from that process return the same connection; each checkout requires a matching checkin before another caller can use it.

If all connections are checked out, new callers attempting to check out will be added to a FIFO queue. Callers waiting in the queue will be given connections as they become available.

Callers are monitored. If a caller crashes, its connection is closed, and a replacement is opened when a waiting caller needs one and capacity permits.

```gleam
import database
import db_pool
import gleam/erlang/process

pub fn main() -> Nil {
  let name = process.new_name("db_pool")

  let db_pool =
    db_pool.new()
    |> db_pool.size(5)
    |> db_pool.on_open(database.open)
    |> db_pool.on_close(database.close)

  let assert Ok(pool) = db_pool.start(db_pool, name, 1000)
  let pool = pool.data

  let assert Ok(_users) =
    db_pool.with_connection(pool, 500, 30_000, fn(conn) {
      database.query("SELECT * FROM users", conn)
    })

  let assert Ok(_) = db_pool.shutdown(pool, 1000)

  Nil
}
```

## Installation

```sh
gleam add db_pool
```

## Error handling

All checkout and shutdown operations return `Result(value, PoolError(err))`. The three error variants are:

- **`ConnectionError(err)`** — wraps an error returned by the `on_open` or `on_close` callback. The inner `err` type is determined by your callback.
- **`ConnectionTimeout`** — the checkout request timed out while waiting in the queue. No connection was available within the specified `timeout`.
- **`ConnectionUnavailable`** — the request was dropped by the CoDel algorithm due to sustained overload, the pool shut down while the caller was waiting, or a checkout or shutdown was requested while the pool was draining.

Calls to an unreachable pool panic.

## Checkout and checkin

`with_connection` (shown above) is the recommended API — it automatically checks the connection back in when the callback returns. For cases where you need manual control over the connection lifecycle, use `checkout` and `checkin` directly:

```gleam
// timeout: 500ms queue wait, deadline: 30s max hold time
let assert Ok(conn) = db_pool.checkout(pool, 500, 30_000)

// Use the connection...
let _users = database.query("SELECT * FROM users", conn)

// Return it to the pool when done.
db_pool.checkin(pool, conn)
```

The `deadline` parameter sets the maximum time in milliseconds that a connection may be held. If the caller has not checked in by then, the pool removes the lease and starts closing the connection. The caller must stop using that connection. Closing runs asynchronously, and a replacement is opened only when demand and capacity permit.

Re-entrant: calling `checkout` again from the same process returns the already checked-out connection. The original deadline is preserved — a second checkout cannot extend it.

## Capacity and idle connections

By default, the pool opens `size` connections at startup. Set `max_idle_connections` to open fewer initially and grow on demand, up to `size`:

```gleam
let db_pool =
  db_pool.new()
  |> db_pool.size(10)
  |> db_pool.max_idle_connections(2)
  |> db_pool.max_idle_time(30_000)
  |> db_pool.on_open(database.open)
  |> db_pool.on_close(database.close)
```

Connections being opened or closed occupy capacity alongside idle and checked-out connections. A closing connection releases its slot when its worker reports or exits. Returning a connection closes it if the idle set is already at `max_idle_connections`.

`max_idle_time` is disabled by default. When configured, the pool checks idle connections every `max(max_idle_time / 2, 1000)` milliseconds and schedules closes for those beyond the idle limit. Limits below two seconds use a one-second sweep; zero and negative limits are clamped to one millisecond. Scheduling and callback execution can delay completion beyond the idle limit.

## CoDel queue management

The pool uses the [CoDel](https://en.wikipedia.org/wiki/CoDel) (Controlled Delay) algorithm to shed load under sustained overload. When queue delay exceeds the target for a full measurement interval, the pool begins dropping requests with `ConnectionUnavailable` instead of letting them wait indefinitely.

Two parameters control CoDel behavior:

- **`queue_target`** — the maximum acceptable queue delay in milliseconds (default: 50ms).
- **`queue_interval`** — the length of each measurement interval in milliseconds (default: 1000ms).

```gleam
let db_pool =
  db_pool.new()
  |> db_pool.size(10)
  |> db_pool.queue_target(100)
  |> db_pool.queue_interval(2000)
  |> db_pool.on_open(database.open)
  |> db_pool.on_close(database.close)
```

Under normal load, CoDel has no effect — requests are served immediately or within the target delay. It only activates when the pool is sustainedly overloaded, preventing unbounded queue growth.

## Supervision

Use `supervised` to add the pool to a supervision tree:

```gleam
import database
import db_pool
import gleam/erlang/process
import gleam/otp/static_supervisor

pub fn main() {
  let db_pool =
    db_pool.new()
    |> db_pool.size(5)
    |> db_pool.on_open(database.open)
    |> db_pool.on_close(database.close)

  let name = process.new_name("db_pool")

  static_supervisor.new(static_supervisor.OneForOne)
  |> static_supervisor.add(db_pool.supervised(db_pool, name, 5000))
  |> static_supervisor.start
}
```

The pool is started with a `Transient` restart strategy — it is restarted only if it terminates abnormally.

The timeout passed to `supervised` limits initialization. The supervisor's shutdown allowance is `max(timeout, 6000)` milliseconds, giving the pool its five-second exit drain plus one second of grace.

## Shutdown

Runtime close callbacks run in monitored, unlinked worker processes, so a slow close does not block the pool actor. Initial startup failure cleanup still closes connections inside the initializing pool process.

`shutdown(pool, timeout)` rejects waiting callers and new requests with `ConnectionUnavailable`, starts closing active and idle connections, and waits for outstanding opens and closes. Successful opens arriving while draining are closed. If all workers finish, shutdown returns early; otherwise, the pool stops waiting when the timeout expires. Zero and negative timeouts allow no drain wait.

`Ok(Nil)` means the pool finished shutting down. It does not guarantee that every connection closed successfully. Existing close workers can continue after the pool exits, and an opener that finishes after exit closes a successful result that the pool never accepted.

The drain timeout starts when the pool begins shutdown. The calling process allows an additional five-second response buffer and panics if the pool is unreachable or fails to respond within that allowance. Exit-triggered cleanup uses a five-second drain timeout.

## Reconnection

When a connection is discarded, its owner crashes, or its deadline expires, the pool starts closing the old connection. A replacement is opened after capacity is released, if a caller is waiting. Failed opens are retried while demand remains, with exponential backoff and jitter: the initial retry delay is 500 ms–1 s, and the backoff is capped at 30 s.

## Development

```sh
gleam test  # Run the tests
```

## Acknowledgements

Inspired in part by [`bath`](https://github.com/Pevensie/bath).
