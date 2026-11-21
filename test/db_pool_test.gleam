import db_pool
import gleam/dynamic
import gleam/erlang/atom
import gleam/erlang/process
import gleam/erlang/reference
import gleam/int
import gleam/list
import gleam/otp/actor
import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleeunit
import global_value
import rasa/atomic
import rasa/table

pub fn main() -> Nil {
  gleeunit.main()
}

fn collect_events(
  pool: db_pool.Pool(conn, err),
) -> #(db_pool.Pool(conn, err), process.Subject(db_pool.Event(err))) {
  let events = process.new_subject()
  #(db_pool.on_event(pool, process.send(events, _)), events)
}

fn receive_event(
  events: process.Subject(db_pool.Event(err)),
) -> db_pool.Event(err) {
  let assert Ok(event) = process.receive(events, 1000)
  event
}

fn receive_exit(monitor: process.Monitor) -> process.ExitReason {
  let assert Ok(process.ProcessDown(reason:, ..)) =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(down) { down })
    |> process.selector_receive(1000)
  reason
}

pub fn new_error_test() {
  let db_pool = db_pool.new()

  let name = process.new_name("db_pool_test")

  let assert Error(actor.InitFailed("(db_pool) Failed to open pool connections")) =
    db_pool.start(db_pool, name, 200)
}

pub fn default_open_failure_reports_event_test() {
  let #(pool, events) = collect_events(db_pool.new())
  let name = process.new_name("db_pool_test")

  let assert Error(actor.InitFailed("(db_pool) Failed to open pool connections")) =
    db_pool.start(pool, name, 200)

  assert receive_event(events) == db_pool.OpenFailed(db_pool.ConnectionTimeout)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn partial_startup_failure_closes_opened_connections_test() {
  let opened = atomic.new()
  let closed = process.new_subject()

  let pool =
    db_pool.new()
    |> db_pool.size(3)
    |> db_pool.on_open(fn() {
      case atomic.add_get(opened, 1) {
        3 -> Error(Nil)
        conn -> Ok(conn)
      }
    })
    |> db_pool.on_close(fn(conn) {
      process.send(closed, conn)
      Ok(Nil)
    })

  let name = process.new_name("db_pool_test")
  let assert Error(actor.InitFailed(_)) = db_pool.start(pool, name, 200)

  let assert Ok(first) = process.receive(closed, 0)
  let assert Ok(second) = process.receive(closed, 0)
  assert list.sort([first, second], int.compare) == [1, 2]
  assert process.receive(closed, 0) == Error(Nil)
}

pub fn partial_startup_failure_reports_close_error_test() {
  let opened = atomic.new()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() {
      case atomic.add_get(opened, 1) {
        1 -> Ok(Nil)
        _ -> Error("open failed")
      }
    })
    |> db_pool.on_close(fn(_) { Error("close failed") })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")

  let assert Error(actor.InitFailed("(db_pool) Failed to open pool connections")) =
    db_pool.start(pool, name, 200)

  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError("close failed"))
  assert receive_event(events)
    == db_pool.OpenFailed(db_pool.ConnectionError("open failed"))
  assert process.receive(events, 0) == Error(Nil)
}

pub fn start_test() {
  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(new_pool, events) = collect_events(new_pool)
  let name = process.new_name("db_pool_test")

  let assert Ok(pool) = db_pool.start(new_pool, name, 200)
  let pool = pool.data

  let assert Ok(_) = db_pool.shutdown(pool, 200)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn start_error_test() {
  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Error(Oops) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(new_pool, events) = collect_events(new_pool)
  let name = process.new_name("db_pool_test")

  let assert Error(actor.InitFailed("(db_pool) Failed to open pool connections")) =
    db_pool.start(new_pool, name, 200)

  assert receive_event(events)
    == db_pool.OpenFailed(db_pool.ConnectionError(Oops))
  assert process.receive(events, 0) == Error(Nil)
}

pub fn supervised_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let pool_spec = db_pool.supervised(new_pool, name, 200)

  let assert Ok(_) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool_spec)
    |> static_supervisor.start

  // Verify the pool is functional by checking out and checking in
  let pool = process.named_subject(name)

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
  db_pool.checkin(pool, Nil)
}

pub opaque type Err {
  Oops
}

pub fn with_connection_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let pool_spec = db_pool.supervised(new_pool, name, 200)

  let assert Ok(_) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool_spec)
    |> static_supervisor.start

  let pool = process.named_subject(name)

  let assert Ok("Success") =
    db_pool.with_connection(pool, 200, 30_000, fn(_conn) { "Success" })
}

pub fn with_connection_current_connection_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let pool_spec = db_pool.supervised(new_pool, name, 200)

  let assert Ok(_) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool_spec)
    |> static_supervisor.start

  let pool = process.named_subject(name)

  let assert Ok("Success") =
    db_pool.with_connection(pool, 200, 30_000, fn(conn) {
      let assert Ok(value) =
        db_pool.with_connection(pool, 200, 30_000, fn(conn1) {
          assert conn == conn1

          "Success"
        })

      value
    })
}

pub fn with_connection_exhaustion_test() {
  let pool = db_pool()

  // Two callers hold both connections for 200ms
  let holder1 = process.new_subject()
  process.spawn(fn() {
    use conn <- db_pool.with_connection(pool, 200, 30_000)
    process.send(holder1, conn)
    process.sleep(200)
  })

  let holder2 = process.new_subject()
  process.spawn(fn() {
    use conn <- db_pool.with_connection(pool, 200, 30_000)
    process.send(holder2, conn)
    process.sleep(200)
  })

  // Verify both acquired connections
  let assert Ok(Nil) = process.receive(holder1, 500)
  let assert Ok(Nil) = process.receive(holder2, 500)

  let assert Error(db_pool.ConnectionTimeout) =
    db_pool.with_connection(pool, 50, 30_000, fn(_conn) { "Nope" })
}

pub fn checkout_current_connection_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(new_pool, name, 200)
  let pool = pool.data

  let assert Ok(conn1) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(conn2) = db_pool.checkout(pool, 200, 30_000)

  assert conn1 == conn2

  // A different process gets a different connection
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 200, 30_000)
    process.send(result_subject, result)
  })

  let assert Ok(Ok(conn3)) = process.receive(result_subject, 500)
  assert conn1 != conn3
}

pub fn checkout_depth_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(new_pool, name, 200)
  let pool = pool.data

  // Two nested checkouts of the only connection.
  let assert Ok(conn) = db_pool.checkout(pool, 200, 30_000)
  let assert Ok(_) = db_pool.checkout(pool, 200, 30_000)

  // First checkin only decrements depth: the connection is still held,
  // so another process cannot acquire it yet.
  db_pool.checkin(pool, conn)

  let blocked = process.new_subject()
  process.spawn(fn() {
    process.send(blocked, db_pool.checkout(pool, 50, 30_000))
  })
  let assert Ok(Error(db_pool.ConnectionTimeout)) =
    process.receive(blocked, 500)

  // Second checkin releases the connection for real.
  db_pool.checkin(pool, conn)

  let served = process.new_subject()
  process.spawn(fn() {
    process.send(served, db_pool.checkout(pool, 200, 30_000))
  })
  let assert Ok(Ok(_)) = process.receive(served, 500)
}

pub fn clamp_negative_timeout_deadline_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(new_pool, name, 200)
  let pool = pool.data

  // Negative timeout/deadline must not crash the pool actor.
  let _ = db_pool.checkout(pool, -5, -5)
  db_pool.checkin(pool, Nil)

  // Pool is still alive and serving.
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
  db_pool.checkin(pool, Nil)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn clamp_size_and_interval_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(0)
    |> db_pool.queue_interval(0)
    |> db_pool.queue_target(-1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(new_pool, name, 200)
  let pool = pool.data

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
  db_pool.checkin(pool, Nil)

  process.sleep(20)
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
  db_pool.checkin(pool, Nil)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// With `max_idle_connections` below `size`, the pool opens only that many
/// connections eagerly at startup instead of a full `size`.
pub fn max_idle_connections_limits_startup_opens_test() {
  let opens = atomic.new()

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(5)
    |> db_pool.max_idle_connections(2)
    |> db_pool.on_open(fn() {
      atomic.add(opens, 1)
      Ok(Nil)
    })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  assert atomic.get(opens) == 2

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// With `size` above `max_idle_connections`, the pool starts small and opens
/// new connections on demand when concurrent checkouts exceed the idle set,
/// up to `size`.
pub fn pool_grows_on_demand_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(3)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Three callers check out concurrently. Only one connection exists at
  // startup, so the pool must grow by two to serve them all. The holders
  // report success then hold (without checking in) so all three are held
  // at once; shutdown reclaims the active connections.
  let collector = process.new_subject()

  list.repeat(Nil, 3)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let result = db_pool.checkout(pool, 1000, 30_000)
      process.send(collector, result)
      process.sleep(300)
    })
  })

  let assert Ok(Ok(_)) = process.receive(collector, 2000)
  let assert Ok(Ok(_)) = process.receive(collector, 2000)
  let assert Ok(Ok(_)) = process.receive(collector, 2000)

  let assert Ok(_) = db_pool.shutdown(pool, 500)
}

/// Once a burst subsides, checkins beyond `max_idle_connections` close their
/// connection instead of returning it to the idle set, shrinking the pool.
pub fn checkin_beyond_idle_cap_closes_connection_test() {
  let closes = atomic.new()

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(3)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) {
      atomic.add(closes, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Grow to 3 by holding all three connections concurrently, then check them
  // all back in.
  let collector = process.new_subject()
  list.repeat(Nil, 3)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let assert Ok(conn) = db_pool.checkout(pool, 1000, 30_000)
      process.send(collector, Nil)
      process.sleep(150)
      db_pool.checkin(pool, conn)
    })
  })

  let assert Ok(Nil) = process.receive(collector, 2000)
  let assert Ok(Nil) = process.receive(collector, 2000)
  let assert Ok(Nil) = process.receive(collector, 2000)

  // Wait for the three checkins to be processed. With a cap of 1, two of the
  // three returned connections are closed.
  process.sleep(300)
  assert atomic.get(closes) == 2

  let assert Ok(_) = db_pool.shutdown(pool, 500)
}

/// With `max_idle_time` set, connections that sit idle past the limit are
/// closed by the periodic reap sweep and not replaced. The pool regrows on
/// demand afterwards.
pub fn idle_connections_reaped_after_max_idle_time_test() {
  let closes = atomic.new()

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.max_idle_time(100)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) {
      atomic.add(closes, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Both connections start idle. The reap interval is max(100/2, 1000) = 1000ms;
  // after it fires, both connections (idle far longer than 100ms) are closed.
  process.sleep(1300)
  assert atomic.get(closes) == 2

  // The pool regrows on demand after reaping to zero.
  let assert Ok(conn) = db_pool.checkout(pool, 1000, 30_000)
  db_pool.checkin(pool, conn)

  let assert Ok(_) = db_pool.shutdown(pool, 500)
}

/// A failed open with a waiter still queued is retried on backoff until it
/// succeeds and serves the waiter.
pub fn failed_open_retries_while_waiter_queued_test() {
  let flag =
    table.new()
    |> table.with_access(table.Public)
    |> table.build()

  let assert Ok(Nil) = table.insert(flag, "open", True)

  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() {
      case table.lookup(flag, "open") {
        Ok(True) -> Ok(Nil)
        _ -> Error(Nil)
      }
    })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(pool, events) = collect_events(pool)
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Caller A holds the only connection.
  let caller_a =
    process.spawn_unlinked(fn() {
      let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
      process.sleep(30_000)
    })
  process.sleep(20)

  // Caller B waits (pool is full).
  let result = process.new_subject()
  process.spawn(fn() {
    process.send(result, db_pool.checkout(pool, 5000, 30_000))
  })
  process.sleep(20)

  // Break opens, then free A's connection. The demand-driven replacement open
  // fails; because B is still queued the pool schedules a retry.
  let assert Ok(Nil) = table.insert(flag, "open", False)
  process.kill(caller_a)
  assert receive_event(events)
    == db_pool.OpenFailed(db_pool.ConnectionError(Nil))

  // Repair opens; the retry (first backoff ~0.5-1s) now succeeds and serves B.
  let assert Ok(Nil) = table.insert(flag, "open", True)

  let assert Ok(Ok(Nil)) = process.receive(result, 3000)

  let assert Ok(Nil) = table.drop(flag)
  let assert Ok(_) = db_pool.shutdown(pool, 500)
}

/// A `handle_open` that panics is treated as a failed open: the in-flight
/// count does not leak, so the pool can still open once opens recover and
/// serve the queued waiter.
pub fn opener_panic_does_not_leak_capacity_test() {
  let flag =
    table.new()
    |> table.with_access(table.Public)
    |> table.build()

  let assert Ok(Nil) = table.insert(flag, "mode", "ok")

  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() {
      case table.lookup(flag, "mode") {
        Ok("ok") -> Ok(Nil)
        _ -> panic as "boom"
      }
    })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Caller A holds the only connection.
  let caller_a =
    process.spawn_unlinked(fn() {
      let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
      process.sleep(30_000)
    })
  process.sleep(20)

  // Caller B waits (pool is full).
  let result = process.new_subject()
  process.spawn(fn() {
    process.send(result, db_pool.checkout(pool, 5000, 30_000))
  })
  process.sleep(20)

  // Make opens panic, then free A's connection. The replacement opener panics
  // without delivering a result. The pool retries after the panic and after
  // opening successfully, serves B.
  let assert Ok(Nil) = table.insert(flag, "mode", "panic")

  process.kill(caller_a)
  process.sleep(50)

  let assert Ok(Nil) = table.insert(flag, "mode", "ok")

  let assert Ok(Ok(Nil)) = process.receive(result, 3000)

  let assert Ok(Nil) = table.drop(flag)
  let assert Ok(Nil) = db_pool.shutdown(pool, 500)
}

/// A burst of waiters never drives the live connection count above `size`,
/// even as the pool grows on demand and sheds beyond the idle cap.
pub fn capacity_invariant_under_burst_test() {
  let opens = atomic.new()
  let closes = atomic.new()
  let size = 3

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(size)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() {
      atomic.add(opens, 1)
      Ok(reference.new())
    })
    |> db_pool.on_close(fn(_) {
      atomic.add(closes, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let count = 20

  list.repeat(Nil, count)
  |> list.each(fn(_) {
    process.spawn(fn() {
      case db_pool.checkout(pool, 2000, 30_000) {
        Ok(conn) -> {
          process.sleep(30)
          db_pool.checkin(pool, conn)
        }
        Error(_) -> Nil
      }
    })
  })

  // Sample the live count repeatedly while the burst is in flight.
  // It must never exceed `size`.
  assert_expected_open_count(opens, closes, size, 40)

  let assert Ok(Nil) = db_pool.shutdown(pool, 500)
}

fn assert_expected_open_count(
  opens: atomic.Atomic,
  closes: atomic.Atomic,
  max: Int,
  samples: Int,
) -> Nil {
  case samples <= 0 {
    True -> Nil
    False -> {
      assert atomic.get(opens) - atomic.get(closes) <= max

      process.sleep(5)
      assert_expected_open_count(opens, closes, max, samples - 1)
    }
  }
}

/// Shutting down while an open is in flight drains it: the connection that
/// arrives after shutdown begins is closed rather than leaked, and the
/// shutdown caller still receives `Ok(Nil)`.
pub fn shutdown_with_pending_open_drains_connection_test() {
  let opens = atomic.new()
  let closes = atomic.new()

  let flag =
    table.new()
    |> table.with_access(table.Public)
    |> table.build()

  let assert Ok(Nil) = table.insert(flag, "slow", False)

  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() {
      atomic.add(opens, 1)
      case table.lookup(flag, "slow") {
        Ok(True) -> process.sleep(300)
        _ -> Nil
      }
      Ok(reference.new())
    })
    |> db_pool.on_close(fn(_) {
      atomic.add(closes, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // From now on new opens are slow.
  let assert Ok(Nil) = table.insert(flag, "slow", True)

  // Caller A takes the one idle connection and holds it.
  let ack = process.new_subject()
  process.spawn(fn() {
    let assert Ok(_) = db_pool.checkout(pool, 1000, 30_000)
    process.send(ack, Nil)
    process.sleep(5000)
  })
  let assert Ok(Nil) = process.receive(ack, 1000)

  // Caller B checks out: pool is not at capacity, so an opener is spawned with
  // a slow open still in flight.
  process.spawn(fn() {
    let _ = db_pool.checkout(pool, 2000, 30_000)
    Nil
  })
  process.sleep(50)

  // Shut down while the open is in flight. The pool drains: it stays alive to
  // close the connection the opener delivers, then replies Ok.
  let assert Ok(Nil) = db_pool.shutdown(pool, 1000)

  // Every opened connection has been closed; nothing leaked.
  assert atomic.get(opens) == atomic.get(closes)
  assert atomic.get(opens) == 2

  let assert Ok(Nil) = table.drop(flag)
}

pub fn failed_open_during_shutdown_reports_event_test() {
  let opened = atomic.new()
  let opening = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() {
      case atomic.add_get(opened, 1) {
        1 -> Ok(Nil)
        _ -> {
          let gate = process.new_subject()
          process.send(opening, gate)
          let assert Ok(Nil) = process.receive(gate, 1000)
          Error("open failed")
        }
      }
    })
    |> db_pool.on_close(fn(_) {
      process.send(closed, Nil)
      Ok(Nil)
    })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
  let checkout_result = process.new_subject()
  process.spawn(fn() {
    process.send(checkout_result, db_pool.checkout(pool, 2000, 30_000))
  })
  let assert Ok(gate) = process.receive(opening, 1000)

  let shutdown_result = process.new_subject()
  process.spawn(fn() {
    process.send(shutdown_result, db_pool.shutdown(pool, 2000))
  })
  let assert Ok(Nil) = process.receive(closed, 1000)
  process.send(gate, Nil)

  assert receive_event(events)
    == db_pool.OpenFailed(db_pool.ConnectionError("open failed"))
  let assert Ok(Ok(Nil)) = process.receive(shutdown_result, 1000)
  let assert Ok(Error(db_pool.ConnectionUnavailable)) =
    process.receive(checkout_result, 1000)
  assert atomic.get(opened) == 2
  assert process.receive(events, 0) == Error(Nil)
}

pub fn shutdown_reason_treated_as_normal_test() {
  let name = process.new_name("db_pool_test")

  let new_pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(new_pool, events) = collect_events(new_pool)
  let assert Ok(started) = db_pool.start(new_pool, name, 200)
  let pid = started.pid
  let monitor = process.monitor(pid)

  process.send_abnormal_exit(pid, atom.create("shutdown"))

  assert receive_event(events)
    == db_pool.Exiting(
      process.Abnormal(atom.to_dynamic(atom.create("shutdown"))),
    )
  let _ = receive_exit(monitor)

  assert !process.is_alive(pid)
}

pub fn checkout_checkin_test() {
  let pool = db_pool()

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  db_pool.checkin(pool, Nil)
}

pub fn checkout_exhaustion_test() {
  let pool = db_pool()

  // Two callers hold both connections for 200ms
  let holder1 = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 200, 30_000)
    process.send(holder1, result)
    process.sleep(200)
    db_pool.checkin(pool, Nil)
  })

  let holder2 = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 200, 30_000)
    process.send(holder2, result)
    process.sleep(200)
    db_pool.checkin(pool, Nil)
  })

  // Verify both acquired connections
  let assert Ok(Ok(Nil)) = process.receive(holder1, 500)
  let assert Ok(Ok(Nil)) = process.receive(holder2, 500)

  // Third caller should time out -- pool exhausted for another ~150ms
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 50, 30_000)
    process.send(result_subject, result)
  })

  let assert Ok(Error(db_pool.ConnectionTimeout)) =
    process.receive(result_subject, 500)
}

pub fn caller_down_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(int.random(10)) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let caller =
    process.spawn_unlinked(fn() {
      let assert Ok(_conn) = db_pool.checkout(pool, 100, 30_000)

      process.sleep_forever()
    })

  process.sleep(200)

  process.kill(caller)

  let assert Ok(_conn) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn waiting_caller_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // First caller holds the connection for 200ms
  process.spawn(fn() {
    let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
    process.sleep(200)
    db_pool.checkin(pool, Nil)
  })

  // Give time for first caller to acquire
  process.sleep(50)

  // Second caller waits -- should receive the connection after first returns
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 500, 30_000)
    process.send(result_subject, result)
  })

  let assert Ok(Ok(Nil)) = process.receive(result_subject, 1000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn waiting_caller_timeout_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 100)
  let pool = pool.data

  // First caller holds the connection for 200ms
  process.spawn(fn() {
    let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

    process.sleep(200)

    db_pool.checkin(pool, Nil)
  })

  // Give time for first caller to acquire
  process.sleep(20)

  // Second caller times out after 50ms — connection won't be back for ~180ms
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 50, 30_000)
    process.send(result_subject, result)
  })

  let assert Ok(Error(db_pool.ConnectionTimeout)) =
    process.receive(result_subject, 500)

  process.sleep(250)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn pool_exit_test() {
  let name = process.new_name("db_pool_test")

  let db_pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(db_pool, events) = collect_events(db_pool)
  let assert Ok(pool) = db_pool.start(db_pool, name, 200)
  let pool = pool.data

  let assert Ok(pid) = process.subject_owner(pool)
  let monitor = process.monitor(pid)

  process.send_exit(pid)
  assert receive_event(events) == db_pool.Exiting(process.Normal)
  assert receive_exit(monitor) == process.Normal
  assert !process.is_alive(pid)
}

/// When a caller holds a connection past its deadline, the pool forcefully
/// replaces the connection and subsequent checkouts succeed.
pub fn deadline_expires_and_pool_recovers_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(int.random(10_000)) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // First caller checks out with a 50ms deadline, then holds it forever
  process.spawn_unlinked(fn() {
    let assert Ok(_conn) = db_pool.checkout(pool, 200, 50)
    // Hold the connection indefinitely (deadline should fire after 50ms)
    process.sleep_forever()
  })

  // Wait for the deadline to fire and the replacement connection to be opened
  process.sleep(200)

  // Second caller should be able to check out successfully because the pool
  // replaced the deadline-expired connection
  let assert Ok(_conn) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// When a caller checks in before the deadline, the deadline timer is
/// cancelled and the pool operates normally.
pub fn deadline_cancelled_by_checkin_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Checkout with a 100ms deadline
  let assert Ok(conn) = db_pool.checkout(pool, 200, 100)

  // Return the connection well before the deadline
  db_pool.checkin(pool, conn)

  // Sleep past the deadline period
  process.sleep(200)

  // Pool should still be fully operational -- checkout again
  let assert Ok(_conn2) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// When a deadline fires and a waiting caller exists, the replacement
/// connection is given to the waiter.
pub fn deadline_expires_serves_waiting_caller_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // First caller takes the only connection with a 100ms deadline, holds forever
  process.spawn_unlinked(fn() {
    let assert Ok(_conn) = db_pool.checkout(pool, 200, 100)
    process.sleep_forever()
  })

  // Give time for the first checkout to complete
  process.sleep(50)

  // Second caller tries to checkout -- will wait because pool is exhausted.
  // When the deadline fires after 100ms, the replacement should serve this waiter.
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 500, 30_000)
    process.send(result_subject, result)
  })

  let assert Ok(Ok(Nil)) = process.receive(result_subject, 1000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

// When a waiting caller dies before a connection becomes available,
// the pool skips the dead waiter and serves the next live waiter.
pub fn dead_waiter_skipped_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Caller A takes the only connection
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Caller B enqueues as a waiter, then dies
  let waiter_b =
    process.spawn_unlinked(fn() {
      let _result = db_pool.checkout(pool, 5000, 30_000)
      Nil
    })

  process.sleep(50)

  process.kill(waiter_b)
  process.sleep(50)

  // Caller C enqueues as a waiter
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 5000, 30_000)
    process.send(result_subject, result)
  })

  // Give time for C to enqueue
  process.sleep(50)

  // A returns the connection -- should skip dead B and serve C
  db_pool.checkin(pool, Nil)

  // C should receive the connection
  let assert Ok(Ok(Nil)) = process.receive(result_subject, 500)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// When all waiting callers are dead, the connection returns to idle.
pub fn all_dead_waiters_connection_returns_to_idle_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Caller A takes the only connection
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Caller B enqueues as a waiter, then dies
  let waiter_b =
    process.spawn_unlinked(fn() {
      let _result = db_pool.checkout(pool, 5000, 30_000)
      Nil
    })

  process.sleep(50)

  process.kill(waiter_b)
  process.sleep(50)

  // A returns the connection -- should skip dead B and return conn to idle
  db_pool.checkin(pool, Nil)

  process.sleep(50)

  // A new caller should be able to checkout immediately (conn is idle)
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// When the pool is overloaded and CoDel enters slow mode, waiters that
/// have been in the queue longer than queue_target * 2 are dropped with
/// ConnectionUnavailable.
pub fn codel_drops_slow_waiters_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.queue_target(1)
    |> db_pool.queue_interval(50)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Exhaust the only connection
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Spawn 5 waiters that will be queued
  let collector = process.new_subject()
  list.repeat(Nil, 5)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let result = db_pool.checkout(pool, 5000, 30_000)
      process.send(collector, result)
    })
  })

  // Wait for CoDel to detect overload:
  // - queue_interval=50ms: first poll fires at 50ms, sees delay > 1ms (target),
  //   enters slow mode and drops waiters older than 2ms (target * 2)
  process.sleep(150)

  // Return the connection — may serve one surviving waiter via codel_dequeue
  db_pool.checkin(pool, Nil)

  // Give time for the served waiter to complete
  process.sleep(100)

  // Collect all results
  let results = collect_results(collector, [])

  // At least one waiter should have been dropped with ConnectionUnavailable
  let dropped =
    list.filter(results, fn(r) { r == Error(db_pool.ConnectionUnavailable) })
  assert list.length(dropped) >= 1

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// The CoDel poll loop alone (no checkin happening) drops slow waiters once
/// the queue delay stays above target for a measurement interval. This
/// exercises the poll path specifically. The connection is never returned,
/// so the only mechanism that can drop waiters is the periodic Poll.
pub fn codel_poll_drops_slow_waiters_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.queue_target(1)
    |> db_pool.queue_interval(50)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Exhaust the only connection and never return it.
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Spawn 5 waiters that will queue and never be checked in.
  let collector = process.new_subject()

  list.repeat(Nil, 5)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let result = db_pool.checkout(pool, 5000, 30_000)
      process.send(collector, result)
    })
  })

  // Let several poll intervals elapse so CoDel enters slow mode and the poll
  // loop drops the stale waiters. All without any checkin occurring.
  process.sleep(250)

  let results = collect_results(collector, [])

  let dropped =
    list.filter(results, fn(r) { r == Error(db_pool.ConnectionUnavailable) })

  assert list.length(dropped) == 5

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// The dequeue route sheds waiters too, and every waiter it sheds must be
/// told. A check-in that lands in slow mode with stale waiters at the head of
/// the queue serves the first fresh waiter and drops the ones ahead of it;
/// those callers get `ConnectionUnavailable` rather than being left blocked
/// until their own timeout fires.
///
/// This is the check-in path specifically, not the poll loop: the poll that
/// enters slow mode sheds everything stale in the same call, so the waiters
/// below are queued after it and the check-in lands well before the next one.
pub fn codel_dequeue_drops_slow_waiters_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    // Slow mode sheds anything queued more than queue_target * 2 - 40ms - ago.
    |> db_pool.queue_target(20)
    |> db_pool.queue_interval(200)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Exhaust the only connection, and hold on to it.
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // One waiter to drive the standing queue delay above target. Entering slow
  // mode takes two interval evaluations: the first records the delay, the
  // second judges it and sheds. This waiter being dropped is therefore the
  // signal that the pool has just entered slow mode, which anchors the
  // window below without relying on how long that took.
  let primer = process.new_subject()

  process.spawn(fn() {
    process.send(primer, db_pool.checkout(pool, 3000, 30_000))
  })

  let assert Ok(Error(db_pool.ConnectionUnavailable)) =
    process.receive(primer, 5000)

  // The poll that just shed the primer moved the interval on by a full
  // 200ms, so nothing below can be shed by a poll: the check-in is the only
  // thing left that can do it.
  let collector = process.new_subject()

  // Three waiters that will be roughly 70ms old at the check-in, and so
  // stale.
  list.repeat(Nil, 3)
  |> list.each(fn(_) {
    process.spawn(fn() {
      process.send(collector, db_pool.checkout(pool, 3000, 30_000))
    })
  })

  process.sleep(60)

  // And one that will be roughly 10ms old, and so not.
  process.spawn(fn() {
    process.send(collector, db_pool.checkout(pool, 3000, 30_000))
  })

  process.sleep(10)

  // Runs CoDel in slow mode: the three stale waiters are shed and the fresh
  // one is served.
  db_pool.checkin(pool, Nil)

  process.sleep(100)

  let results = collect_results(collector, [])

  let dropped =
    list.filter(results, fn(r) { r == Error(db_pool.ConnectionUnavailable) })

  assert list.length(dropped) == 3
  assert list.contains(results, Ok(Nil))

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// The same, for a check-in that finds nobody left to serve: when every
/// queued waiter is stale they are all shed and the connection goes back to
/// the idle set. Each shed caller still has to be told.
pub fn codel_dequeue_drops_every_slow_waiter_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.queue_target(20)
    |> db_pool.queue_interval(200)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // As above: the primer being shed marks the moment slow mode was entered,
  // and leaves a full interval before the next poll.
  let primer = process.new_subject()

  process.spawn(fn() {
    process.send(primer, db_pool.checkout(pool, 3000, 30_000))
  })

  let assert Ok(Error(db_pool.ConnectionUnavailable)) =
    process.receive(primer, 5000)

  let collector = process.new_subject()

  list.repeat(Nil, 3)
  |> list.each(fn(_) {
    process.spawn(fn() {
      process.send(collector, db_pool.checkout(pool, 3000, 30_000))
    })
  })

  // Every one of them is now stale, and there is no fresh waiter behind them.
  process.sleep(70)

  db_pool.checkin(pool, Nil)

  process.sleep(100)

  let results = collect_results(collector, [])

  let dropped =
    list.filter(results, fn(r) { r == Error(db_pool.ConnectionUnavailable) })

  assert list.length(dropped) == 3

  // Nobody was served, so the connection went back to the idle set.
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// In fast mode (delay < queue_target), waiters are served immediately
/// without being dropped.
pub fn codel_fast_mode_serves_immediately_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.queue_target(5000)
    |> db_pool.queue_interval(5000)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Exhaust the connection briefly
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Spawn a waiter
  let collector = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 2000, 30_000)
    process.send(collector, result)
  })

  // Let the waiter enqueue
  process.sleep(20)

  // Return the connection quickly — delay will be well under queue_target
  db_pool.checkin(pool, Nil)

  // Waiter should be served, not dropped
  let assert Ok(Ok(Nil)) = process.receive(collector, 500)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn reconnect_after_failed_replacement_test() {
  // Shared flag: when True, handle_open succeeds; when False, it fails.
  let flag =
    table.new()
    |> table.with_access(table.Public)
    |> table.build()

  let assert Ok(Nil) = table.insert(flag, "open", True)

  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() {
      case table.lookup(flag, "open") {
        Ok(True) -> Ok(Nil)
        _ -> Error(Nil)
      }
    })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Check out the only connection
  let caller =
    process.spawn_unlinked(fn() {
      let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)
      // Hold the connection until killed
      process.sleep(30_000)
    })

  // Wait for checkout to complete
  process.sleep(20)

  // Disable handle_open so replacement fails, then kill the caller
  let assert Ok(Nil) = table.insert(flag, "open", False)
  process.kill(caller)

  // Wait for the pool to attempt replacement (and fail)
  process.sleep(50)

  // Pool has 0 usable connections now. Re-enable handle_open so
  // the reconnect backoff timer succeeds on the next attempt.
  let assert Ok(Nil) = table.insert(flag, "open", True)

  // The reconnect timer fires at ~500-1000ms (first backoff).
  // Wait for it, then verify checkout works again.
  let assert Ok(Nil) = db_pool.checkout(pool, 2000, 30_000)
  db_pool.checkin(pool, Nil)

  let assert Ok(Nil) = table.drop(flag)
  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// The pool never opens more connections than `max_size`, even across
/// repeated reconnects from caller crashes. We track live connections
/// and assert it stays within capacity.
pub fn reconnect_respects_max_size_test() {
  let opens = atomic.new()
  let closes = atomic.new()

  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() {
      atomic.add(opens, 1)
      Ok(Nil)
    })
    |> db_pool.on_close(fn(_) {
      atomic.add(closes, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Repeatedly check out and crash the holder so the pool reconnects.
  list.repeat(Nil, 6)
  |> list.each(fn(_) {
    let caller =
      process.spawn_unlinked(fn() {
        let assert Ok(Nil) = db_pool.checkout(pool, 500, 30_000)
        process.sleep(30_000)
      })
    process.sleep(20)
    process.kill(caller)
    process.sleep(20)

    // Live connections must never exceed the pool's max_size.
    let live = atomic.get(opens) - atomic.get(closes)
    assert live <= 2
  })

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

/// When the pool shuts down while callers are waiting in the queue,
/// those callers receive ConnectionUnavailable instead of blocking forever.
pub fn shutdown_drains_waiters_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  // Take the only connection so subsequent checkouts must wait
  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  // Spawn a waiter that will be queued
  let result_subject = process.new_subject()
  process.spawn(fn() {
    let result = db_pool.checkout(pool, 5000, 30_000)
    process.send(result_subject, result)
  })

  // Give time for the waiter to enqueue
  process.sleep(50)

  let assert Ok(_) = db_pool.shutdown(pool, 200)

  // The waiting caller should have received ConnectionUnavailable
  let assert Ok(Error(db_pool.ConnectionUnavailable)) =
    process.receive(result_subject, 500)
}

pub fn on_close_called_on_shutdown_test() {
  let close_count = atomic.new()

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(3)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) {
      atomic.add(close_count, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(_) = db_pool.shutdown(pool, 200)

  assert atomic.get(close_count) == 3
}

pub fn shutdown_closes_active_connections_test() {
  let close_count = atomic.new()

  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) {
      atomic.add(close_count, 1)
      Ok(Nil)
    })

  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(Nil) = db_pool.checkout(pool, 200, 30_000)

  let assert Ok(_) = db_pool.shutdown(pool, 200)

  assert atomic.get(close_count) == 2
}

pub fn shutdown_reports_close_errors_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Error(Oops) })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(_) = db_pool.checkout(pool, 200, 30_000)
  let assert Ok(Nil) = db_pool.shutdown(pool, 200)

  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError(Oops))
  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError(Oops))
  assert process.receive(events, 0) == Error(Nil)
}

pub fn discard_reports_close_error_and_pool_recovers_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Error(Oops) })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)
  db_pool.discard(pool, old)
  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError(Oops))

  let assert Ok(current) = db_pool.checkout(pool, 2000, 30_000)
  assert current != old
  db_pool.checkin(pool, current)
  let assert Ok(Nil) = db_pool.shutdown(pool, 200)
  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError(Oops))
  assert process.receive(events, 0) == Error(Nil)
}

pub fn mismatched_checkin_reports_event_without_releasing_connection_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(conn) = db_pool.checkout(pool, 200, 30_000)
  db_pool.checkin(pool, reference.new())
  assert receive_event(events) == db_pool.UnexpectedCheckin

  let result = process.new_subject()
  process.spawn(fn() {
    let checked_out = db_pool.checkout(pool, 50, 30_000)
    case checked_out {
      Ok(conn) -> db_pool.checkin(pool, conn)
      Error(_) -> Nil
    }
    process.send(result, checked_out)
  })
  let assert Ok(Error(db_pool.ConnectionTimeout)) = process.receive(result, 500)

  let assert Ok(same) = db_pool.checkout(pool, 200, 30_000)
  assert same == conn
  db_pool.checkin(pool, conn)
  db_pool.checkin(pool, conn)
  let assert Ok(Nil) = db_pool.shutdown(pool, 200)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn checkin_by_non_active_caller_ignored_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(pool, events) = collect_events(pool)
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(conn) = db_pool.checkout(pool, 200, 30_000)

  let done = process.new_subject()
  process.spawn(fn() {
    db_pool.checkin(pool, conn)
    process.send(done, Nil)
  })
  let assert Ok(Nil) = process.receive(done, 500)

  process.sleep(50)

  let assert Ok(conn2) = db_pool.checkout(pool, 200, 30_000)
  assert conn == conn2

  db_pool.checkin(pool, conn)
  let assert Ok(_) = db_pool.shutdown(pool, 200)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn pool_exit_abnormal_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(pool, events) = collect_events(pool)
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(pid) = process.subject_owner(pool)
  let monitor = process.monitor(pid)

  process.send_abnormal_exit(pid, "test crash")

  assert receive_event(events)
    == db_pool.Exiting(process.Abnormal(dynamic.string("test crash")))
  let _ = receive_exit(monitor)

  assert process.is_alive(pid) == False
}

pub fn pool_killed_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let #(pool, events) = collect_events(pool)
  let assert Ok(pool) = db_pool.start(pool, name, 200)
  let pool = pool.data

  let assert Ok(pid) = process.subject_owner(pool)
  let monitor = process.monitor(pid)

  process.send_abnormal_exit(pid, atom.create("killed"))

  assert receive_event(events) == db_pool.Exiting(process.Killed)
  let _ = receive_exit(monitor)

  assert process.is_alive(pid) == False
}

// Many callers enqueued in rapid succession used to be able to collide on the
// queue's nanosecond timestamp key, making `queue.push` return Error and
// crashing the whole pool actor via a `let assert`.
// The queue now uses a strictly-unique key, so the pool must survive a burst
// of waiters and eventually serve every one of them.
pub fn many_waiters_enqueued_without_collision_test() {
  let name = process.new_name("db_pool_test")

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(Nil) })
    |> db_pool.on_close(fn(_) { Ok(Nil) })

  let assert Ok(started) = db_pool.start(pool, name, 200)
  let pool = started.data
  let pool_pid = started.pid

  // Hold the single connection so every other caller must enqueue, then
  // release it after a short delay so the queued waiters can be served.
  process.spawn(fn() {
    let assert Ok(Nil) = db_pool.checkout(pool, 1000, 30_000)
    process.sleep(150)
    db_pool.checkin(pool, Nil)
  })

  process.sleep(50)

  // Flood the pool with waiters with no sleeps between spawns, so their
  // enqueue messages are processed back-to-back by the actor.
  let results = process.new_subject()
  let count = 50

  list.repeat(Nil, count)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let res = db_pool.checkout(pool, 2000, 30_000)
      case res {
        Ok(Nil) -> db_pool.checkin(pool, Nil)
        Error(_) -> Nil
      }
      process.send(results, res)
    })
  })

  // Let all waiters enqueue while the holder still owns the connection.
  process.sleep(50)
  assert process.is_alive(pool_pid) == True

  // Every waiter should eventually get served without the pool crashing.
  let collected = collect_all(results, [], count)

  assert list.length(collected) == count
  assert list.all(collected, fn(r) { r == Ok(Nil) })
  assert process.is_alive(pool_pid) == True

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

fn collect_all(
  collector: process.Subject(Result(Nil, db_pool.PoolError(err))),
  acc: List(Result(Nil, db_pool.PoolError(err))),
  remaining: Int,
) -> List(Result(Nil, db_pool.PoolError(err))) {
  case remaining {
    0 -> acc
    _ ->
      case process.receive(collector, 2000) {
        Ok(result) -> collect_all(collector, [result, ..acc], remaining - 1)
        Error(Nil) -> acc
      }
  }
}

fn collect_results(
  collector: process.Subject(Result(Nil, db_pool.PoolError(err))),
  acc: List(Result(Nil, db_pool.PoolError(err))),
) -> List(Result(Nil, db_pool.PoolError(err))) {
  case process.receive(collector, 0) {
    Ok(result) -> collect_results(collector, [result, ..acc])
    Error(Nil) -> acc
  }
}

fn db_pool() -> process.Subject(db_pool.Message(Nil, err)) {
  global_value.create_with_unique_name("db_pool_test", fn() {
    let name = process.new_name("db_pool_test")

    let db_pool =
      db_pool.new()
      |> db_pool.size(2)
      |> db_pool.on_open(fn() { Ok(Nil) })
      |> db_pool.on_close(fn(_) { Ok(Nil) })

    let assert Ok(pool) = db_pool.start(db_pool, name, 200)

    pool.data
  })
}

// --- discard ---

type DiscardEvent {
  Opened(reference.Reference)
  Closed(reference.Reference)
}

fn discard_pool(events: process.Subject(DiscardEvent)) {
  db_pool.new()
  |> db_pool.size(1)
  |> db_pool.on_open(fn() {
    let conn = reference.new()
    process.send(events, Opened(conn))
    Ok(conn)
  })
  |> db_pool.on_close(fn(conn) {
    process.send(events, Closed(conn))
    Ok(Nil)
  })
}

fn start_discard_pool() {
  let events = process.new_subject()
  let name = process.new_name("db_pool_test")
  let assert Ok(pool) = db_pool.start(discard_pool(events), name, 200)
  let pool = pool.data
  let assert Ok(Opened(_)) = process.receive(events, 500)
  #(pool, events)
}

pub fn discard_closes_and_replaces_without_owner_exit_test() {
  let #(pool, events) = start_discard_pool()
  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)

  db_pool.discard(pool, old)
  let assert Ok(Closed(closed)) = process.receive(events, 500)
  assert closed == old

  // The caller stays alive and gets a replacement, never the discarded value.
  let assert Ok(current) = db_pool.checkout(pool, 2000, 30_000)
  assert current != old
  let assert Ok(Opened(opened)) = process.receive(events, 500)
  assert opened == current
  assert process.receive(events, 0) == Error(Nil)

  db_pool.checkin(pool, current)
  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn discard_without_a_checkout_is_ignored_test() {
  let #(pool, events) = start_discard_pool()
  let stray = reference.new()
  db_pool.discard(pool, stray)

  let assert Ok(conn) = db_pool.checkout(pool, 200, 30_000)
  // A synchronous checkout is handled after the discard, so an unguarded
  // discard would have closed this connection.
  assert process.receive(events, 0) == Error(Nil)
  db_pool.checkin(pool, conn)
  assert process.receive(events, 0) == Error(Nil)
  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

pub fn stale_discard_does_not_close_a_newer_checkout_test() {
  let #(pool, events) = start_discard_pool()
  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)
  db_pool.discard(pool, old)
  let assert Ok(Closed(closed)) = process.receive(events, 500)
  assert closed == old

  let assert Ok(current) = db_pool.checkout(pool, 2000, 30_000)
  let _ = process.receive(events, 500)

  db_pool.discard(pool, old)
  let assert Ok(same) = db_pool.checkout(pool, 200, 30_000)
  assert same == current
  assert process.receive(events, 0) == Error(Nil)

  db_pool.checkin(pool, current)
  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

// A check-in for a connection the caller no longer holds used to release
// whatever connection the caller held now, handing a connection still in use
// to another caller.
pub fn stale_checkin_does_not_release_a_newer_checkout_test() {
  let #(pool, events) = start_discard_pool()
  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)

  db_pool.discard(pool, old)
  let assert Ok(Closed(closed)) = process.receive(events, 500)
  assert closed == old

  let assert Ok(current) = db_pool.checkout(pool, 2000, 30_000)
  assert current != old
  let assert Ok(Opened(opened)) = process.receive(events, 500)
  assert opened == current

  let checkout_elsewhere = fn() {
    let result = process.new_subject()
    process.spawn(fn() {
      let checked_out = db_pool.checkout(pool, 50, 30_000)
      case checked_out {
        Ok(conn) -> db_pool.checkin(pool, conn)
        Error(_) -> Nil
      }
      process.send(result, checked_out)
    })
    let assert Ok(result) = process.receive(result, 500)
    result
  }

  db_pool.checkin(pool, old)
  assert checkout_elsewhere() == Error(db_pool.ConnectionTimeout)

  let assert Ok(same) = db_pool.checkout(pool, 200, 30_000)
  assert same == current

  db_pool.checkin(pool, current)
  assert checkout_elsewhere() == Error(db_pool.ConnectionTimeout)

  db_pool.checkin(pool, current)
  assert checkout_elsewhere() == Ok(current)

  let assert Ok(_) = db_pool.shutdown(pool, 200)
}

type CloseStarted {
  CloseStarted(conn: reference.Reference, release: process.Subject(Nil))
}

fn gated_close(
  started: process.Subject(CloseStarted),
  conn: reference.Reference,
) -> Result(Nil, Nil) {
  let release = process.new_subject()

  process.send(started, CloseStarted(conn:, release:))

  let assert Ok(Nil) = process.receive(release, 3000)

  Ok(Nil)
}

fn receive_close(started: process.Subject(CloseStarted)) -> CloseStarted {
  let assert Ok(close) = process.receive(started, 1000)

  close
}

fn shutdown_async(pool: process.Subject(db_pool.Message(conn, err))) {
  let finished = process.new_subject()

  process.spawn(fn() { process.send(finished, db_pool.shutdown(pool, 2000)) })
  finished
}

pub fn blocked_close_does_not_block_available_connection_test() {
  let closing = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(gated_close(closing, _))

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  let pool = started.data
  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)

  db_pool.discard(pool, old)
  let close = receive_close(closing)

  assert close.conn == old

  let assert Ok(other) = db_pool.checkout(pool, 200, 30_000)

  assert other != old

  let finished = shutdown_async(pool)
  let other_close = receive_close(closing)

  assert other_close.conn == other
  assert db_pool.checkout(pool, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert process.receive(finished, 0) == Error(Nil)

  process.send(close.release, Nil)
  process.send(other_close.release, Nil)

  assert process.receive(finished, 1000) == Ok(Ok(Nil))
}

pub fn repeated_slow_closes_retain_capacity_test() {
  let closing = process.new_subject()
  let live = atomic.new()
  let opened = atomic.new()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() {
      assert atomic.add_get(live, 1) == 1
      atomic.add(opened, 1)
      Ok(reference.new())
    })
    |> db_pool.on_close(fn(conn) {
      let result = gated_close(closing, conn)
      atomic.add(live, -1)
      result
    })

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  let pool = started.data

  [1, 2, 3, 4, 5]
  |> list.each(fn(count) {
    let assert Ok(conn) = db_pool.checkout(pool, 500, 30_000)
    db_pool.discard(pool, conn)
    let close = receive_close(closing)

    assert close.conn == conn
    assert db_pool.checkout(pool, 20, 30_000)
      == Error(db_pool.ConnectionTimeout)
    assert atomic.get(opened) == count
    assert atomic.get(live) == 1

    let _ = process.send_after(close.release, 20, Nil)
    let assert Ok(replacement) = db_pool.checkout(pool, 500, 30_000)

    assert replacement != conn
    assert atomic.get(opened) == count + 1

    db_pool.checkin(pool, replacement)
  })

  let finished = shutdown_async(pool)
  let close = receive_close(closing)

  process.send(close.release, Nil)

  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  assert atomic.get(live) == 0
  assert atomic.get(opened) == 6
  assert process.receive(closing, 0) == Error(Nil)
}

pub fn shutdown_waits_for_all_close_workers_test() {
  let closing = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(3)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(gated_close(closing, _))

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  let pool = started.data

  let assert Ok(_) = db_pool.checkout(pool, 200, 30_000)

  let finished = shutdown_async(pool)
  let closes = list.map([1, 2, 3], fn(_) { receive_close(closing) })

  assert process.receive(finished, 0) == Error(Nil)
  assert db_pool.checkout(pool, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert db_pool.shutdown(pool, 200) == Error(db_pool.ConnectionUnavailable)

  let assert [first, ..rest] = closes

  process.send(first.release, Nil)

  assert db_pool.checkout(pool, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert process.receive(finished, 0) == Error(Nil)

  list.each(rest, fn(close) { process.send(close.release, Nil) })

  assert process.receive(finished, 1000) == Ok(Ok(Nil))
}

pub fn successful_open_during_shutdown_waits_for_close_test() {
  let opening = process.new_subject()
  let closing = process.new_subject()
  let opened = atomic.new()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() {
      case atomic.add_get(opened, 1) {
        1 -> Nil
        _ -> {
          let release = process.new_subject()
          process.send(opening, release)
          let assert Ok(Nil) = process.receive(release, 3000)
          Nil
        }
      }
      Ok(reference.new())
    })
    |> db_pool.on_close(gated_close(closing, _))

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  let pool = started.data

  let assert Ok(initial) = db_pool.checkout(pool, 200, 30_000)

  let waiting = process.new_subject()

  process.spawn(fn() {
    process.send(waiting, db_pool.checkout(pool, 2000, 30_000))
  })

  let assert Ok(release_open) = process.receive(opening, 1000)

  let finished = shutdown_async(pool)
  let first_close = receive_close(closing)

  assert first_close.conn == initial
  assert process.receive(waiting, 1000)
    == Ok(Error(db_pool.ConnectionUnavailable))

  process.send(first_close.release, Nil)

  assert db_pool.checkout(pool, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert process.receive(finished, 0) == Error(Nil)

  process.send(release_open, Nil)

  let late_close = receive_close(closing)

  assert late_close.conn != initial
  assert db_pool.checkout(pool, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert process.receive(finished, 0) == Error(Nil)

  process.send(late_close.release, Nil)

  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  assert atomic.get(opened) == 2
  assert process.receive(closing, 0) == Error(Nil)
}

pub fn panicking_close_releases_capacity_test() {
  let closed = atomic.new()

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) {
      case atomic.add_get(closed, 1) {
        1 -> panic as "close failed"
        _ -> Ok(Nil)
      }
    })

  let #(pool, events) = collect_events(pool)

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  let pool = started.data

  let assert Ok(old) = db_pool.checkout(pool, 200, 30_000)

  db_pool.discard(pool, old)

  let assert db_pool.CloseWorkerFailed(process.Abnormal(_)) =
    receive_event(events)

  let assert Ok(current) = db_pool.checkout(pool, 500, 30_000)

  assert current != old

  assert db_pool.shutdown(pool, 200) == Ok(Nil)
  assert atomic.get(closed) == 2
  assert process.receive(events, 0) == Error(Nil)
}

pub fn panicking_close_does_not_wedge_shutdown_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(_) { panic as "close failed" })

  let #(pool, events) = collect_events(pool)

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  assert db_pool.shutdown(started.data, 200) == Ok(Nil)

  let assert db_pool.CloseWorkerFailed(process.Abnormal(_)) =
    receive_event(events)

  assert process.receive(events, 0) == Error(Nil)
}

pub fn pool_exit_waits_for_close_worker_test() {
  let closing = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(gated_close(closing, _))

  let #(pool, events) = collect_events(pool)

  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  let monitor = process.monitor(started.pid)

  process.send_exit(started.pid)
  let close = receive_close(closing)

  assert receive_event(events) == db_pool.Exiting(process.Normal)
  assert db_pool.checkout(started.data, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)

  assert process.is_alive(started.pid)

  process.send(close.release, Nil)

  assert receive_exit(monitor) == process.Normal
}

type OpenStarted {
  OpenStarted(
    conn: reference.Reference,
    pid: process.Pid,
    release: process.Subject(Nil),
  )
}

fn gated_open(
  opening: process.Subject(OpenStarted),
) -> Result(reference.Reference, Nil) {
  let conn = reference.new()
  let release = process.new_subject()
  process.send(opening, OpenStarted(conn:, pid: process.self(), release:))
  let assert Ok(Nil) = process.receive(release, 3000)
  Ok(conn)
}

fn receive_open(opening: process.Subject(OpenStarted)) -> OpenStarted {
  let assert Ok(open) = process.receive(opening, 1000)
  open
}

fn kill_pool(pid: process.Pid) {
  let monitor = process.monitor(pid)
  process.unlink(pid)
  process.kill(pid)
  assert receive_exit(monitor) == process.Killed
}

pub fn open_finishing_after_pool_death_is_closed_test() {
  let opening = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { gated_open(opening) })
    |> db_pool.on_close(fn(conn) {
      process.send(closed, conn)
      Ok(Nil)
    })
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)

  kill_pool(started.pid)
  process.send(open.release, Nil)

  assert process.receive(closed, 1000) == Ok(open.conn)
  assert receive_exit(monitor) == process.Normal
  assert process.receive(closed, 0) == Error(Nil)
}

pub fn late_open_cleanup_reports_close_error_test() {
  let opening = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { gated_open(opening) })
    |> db_pool.on_close(fn(_) { Error(Nil) })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)

  kill_pool(started.pid)
  process.send(open.release, Nil)

  assert receive_event(events)
    == db_pool.CloseFailed(db_pool.ConnectionError(Nil))
  assert receive_exit(monitor) == process.Normal
  assert process.receive(events, 0) == Error(Nil)
}

pub fn failed_open_after_pool_death_does_not_close_test() {
  let opening = process.new_subject()
  let closed = atomic.new()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() {
      let assert Ok(_) = gated_open(opening)
      Error(Nil)
    })
    |> db_pool.on_close(fn(_) {
      atomic.add(closed, 1)
      Ok(Nil)
    })
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)

  kill_pool(started.pid)
  process.send(open.release, Nil)

  assert receive_exit(monitor) == process.Normal
  assert atomic.get(closed) == 0
}

pub fn open_is_closed_when_pool_dies_before_acceptance_test() {
  let opening = process.new_subject()
  let opened = atomic.new()
  let closed = process.new_subject()
  let blocked = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.max_idle_connections(1)
    |> db_pool.on_open(fn() {
      case atomic.add_get(opened, 1) {
        1 -> Ok(reference.new())
        _ -> gated_open(opening)
      }
    })
    |> db_pool.on_close(fn(conn) {
      process.send(closed, conn)
      Ok(Nil)
    })
    |> db_pool.on_event(fn(event) {
      case event {
        db_pool.UnexpectedCheckin -> {
          let release = process.new_subject()
          process.send(blocked, release)
          let assert Ok(Nil) = process.receive(release, 3000)
          Nil
        }
        _ -> Nil
      }
    })
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  let pool = started.data
  let assert Ok(_) = db_pool.checkout(pool, 200, 30_000)
  let waiting = process.new_subject()
  process.spawn(fn() {
    process.send(waiting, db_pool.checkout(pool, 20, 30_000))
  })
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)
  assert process.receive(waiting, 1000) == Ok(Error(db_pool.ConnectionTimeout))

  db_pool.checkin(pool, reference.new())
  let assert Ok(_) = process.receive(blocked, 1000)
  process.send(open.release, Nil)
  assert process.receive(closed, 20) == Error(Nil)
  assert process.is_alive(open.pid)

  kill_pool(started.pid)

  assert process.receive(closed, 1000) == Ok(open.conn)
  assert receive_exit(monitor) == process.Normal
  assert process.receive(closed, 0) == Error(Nil)
}

fn accepted_open_is_not_closed_twice(draining: Bool) {
  let opening = process.new_subject()
  let closing = process.new_subject()
  let closed = process.new_subject()
  let closes = atomic.new()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { gated_open(opening) })
    |> db_pool.on_close(fn(conn) {
      atomic.add(closes, 1)
      let result = gated_close(closing, conn)
      process.send(closed, conn)
      result
    })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)

  case draining {
    True -> {
      process.send_exit(started.pid)
      assert receive_event(events) == db_pool.Exiting(process.Normal)
      assert db_pool.checkout(started.data, 200, 30_000)
        == Error(db_pool.ConnectionUnavailable)
    }
    False -> Nil
  }

  process.send(open.release, Nil)
  let close = receive_close(closing)
  assert close.conn == open.conn

  kill_pool(started.pid)

  assert receive_exit(monitor) == process.Normal
  assert atomic.get(closes) == 1
  process.send(close.release, Nil)
  assert process.receive(closed, 1000) == Ok(open.conn)
  assert process.receive(closing, 0) == Error(Nil)
}

pub fn accepted_open_is_not_closed_twice_after_pool_death_test() {
  accepted_open_is_not_closed_twice(False)
}

pub fn draining_open_is_not_closed_twice_after_pool_death_test() {
  accepted_open_is_not_closed_twice(True)
}

pub fn late_open_is_not_delivered_to_restarted_pool_test() {
  let opening = process.new_subject()
  let old_closed = process.new_subject()
  let new_closed = process.new_subject()
  let name = process.new_name("db_pool_test")
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { gated_open(opening) })
    |> db_pool.on_close(fn(conn) {
      process.send(old_closed, conn)
      Ok(Nil)
    })
  let assert Ok(started) = db_pool.start(pool, name, 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let monitor = process.monitor(open.pid)

  kill_pool(started.pid)

  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(conn) {
      process.send(new_closed, conn)
      Ok(Nil)
    })
  let assert Ok(restarted) = db_pool.start(pool, name, 200)
  process.send(open.release, Nil)

  assert process.receive(old_closed, 1000) == Ok(open.conn)
  assert receive_exit(monitor) == process.Normal

  let assert Ok(current) = db_pool.checkout(restarted.data, 200, 30_000)
  assert current != open.conn
  assert db_pool.shutdown(restarted.data, 200) == Ok(Nil)
  assert process.receive(new_closed, 1000) == Ok(current)
  assert process.receive(new_closed, 0) == Error(Nil)
  assert process.receive(old_closed, 0) == Error(Nil)
}

pub fn shutdown_abandons_blocked_closes_test() {
  let closing = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(2)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(conn) {
      let result = gated_close(closing, conn)
      process.send(closed, conn)
      result
    })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  let monitor = process.monitor(started.pid)
  let finished = process.new_subject()
  process.spawn(fn() {
    process.send(finished, db_pool.shutdown(started.data, 200))
  })
  let first = receive_close(closing)
  let second = receive_close(closing)

  assert first.conn != second.conn
  assert db_pool.checkout(started.data, 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)
  assert db_pool.shutdown(started.data, 200)
    == Error(db_pool.ConnectionUnavailable)
  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  assert receive_event(events) == db_pool.DrainTimedOut(2)
  assert receive_exit(monitor) == process.Normal
  assert process.receive(closed, 0) == Error(Nil)

  process.send(first.release, Nil)
  process.send(second.release, Nil)

  let assert Ok(first_closed) = process.receive(closed, 1000)
  let assert Ok(second_closed) = process.receive(closed, 1000)
  assert first_closed != second_closed
  assert process.receive(events, 0) == Error(Nil)
}

fn immediate_shutdown_abandons_close(timeout: Int) {
  let closing = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(conn) {
      let result = gated_close(closing, conn)
      process.send(closed, conn)
      result
    })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  let monitor = process.monitor(started.pid)

  assert db_pool.shutdown(started.data, timeout) == Ok(Nil)
  let close = receive_close(closing)
  assert receive_event(events) == db_pool.DrainTimedOut(1)
  assert receive_exit(monitor) == process.Normal

  process.send(close.release, Nil)
  assert process.receive(closed, 1000) == Ok(close.conn)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn zero_shutdown_timeout_abandons_close_test() {
  immediate_shutdown_abandons_close(0)
}

pub fn negative_shutdown_timeout_is_clamped_test() {
  immediate_shutdown_abandons_close(-6000)
}

pub fn zero_shutdown_timeout_without_workers_finishes_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { Ok(Nil) })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)

  assert db_pool.shutdown(started.data, 0) == Ok(Nil)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn open_finishing_after_drain_deadline_is_closed_test() {
  let opening = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.max_idle_connections(0)
    |> db_pool.on_open(fn() { gated_open(opening) })
    |> db_pool.on_close(fn(conn) {
      process.send(closed, conn)
      Ok(Nil)
    })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  assert db_pool.checkout(started.data, 20, 30_000)
    == Error(db_pool.ConnectionTimeout)
  let open = receive_open(opening)
  let opener_monitor = process.monitor(open.pid)
  let pool_monitor = process.monitor(started.pid)

  assert db_pool.shutdown(started.data, 100) == Ok(Nil)
  assert receive_exit(pool_monitor) == process.Normal
  assert process.is_alive(open.pid)
  assert process.receive(events, 0) == Error(Nil)

  process.send(open.release, Nil)

  assert process.receive(closed, 1000) == Ok(open.conn)
  assert receive_exit(opener_monitor) == process.Normal
  assert process.receive(closed, 0) == Error(Nil)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn pool_exit_abandons_blocked_close_after_deadline_test() {
  let closing = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(conn) {
      let release = process.new_subject()
      process.send(closing, CloseStarted(conn:, release:))
      let assert Ok(Nil) = process.receive(release, 10_000)
      process.send(closed, conn)
      Ok(Nil)
    })
  let #(pool, events) = collect_events(pool)
  let assert Ok(started) =
    db_pool.start(pool, process.new_name("db_pool_test"), 200)
  let monitor = process.monitor(started.pid)

  process.send_exit(started.pid)
  let close = receive_close(closing)

  assert receive_event(events) == db_pool.Exiting(process.Normal)
  assert process.receive(events, 100) == Error(Nil)
  assert process.is_alive(started.pid)
  assert process.receive(events, 6000) == Ok(db_pool.DrainTimedOut(1))
  assert receive_exit(monitor) == process.Normal

  process.send(close.release, Nil)
  assert process.receive(closed, 1000) == Ok(close.conn)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn supervised_timeout_preserves_initialisation_limit_test() {
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() {
      process.sleep(100)
      Ok(Nil)
    })
  let name = process.new_name("db_pool_test")
  let spec = db_pool.supervised(pool, name, 20)

  assert spec.child_type == supervision.Worker(6000)
  assert spec.restart == supervision.Transient
  assert spec.start() == Error(actor.InitTimeout)
  assert db_pool.supervised(pool, name, 7000).child_type
    == supervision.Worker(7000)
}

pub fn supervisor_allows_close_beyond_initialisation_timeout_test() {
  let closing = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(gated_close(closing, _))
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(supervisor) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(db_pool.supervised(pool, name, 50))
    |> static_supervisor.start
  let assert Ok(pool_pid) = process.named(name)
  let pool_monitor = process.monitor(pool_pid)
  let supervisor_monitor = process.monitor(supervisor.pid)
  process.unlink(supervisor.pid)

  process.send_abnormal_exit(supervisor.pid, atom.create("shutdown"))
  let close = receive_close(closing)
  let assert db_pool.Exiting(_) = receive_event(events)

  assert process.receive(events, 100) == Error(Nil)
  assert process.is_alive(pool_pid)
  assert process.is_alive(supervisor.pid)
  assert db_pool.checkout(process.named_subject(name), 200, 30_000)
    == Error(db_pool.ConnectionUnavailable)

  process.send(close.release, Nil)

  let _ = receive_exit(pool_monitor)
  let _ = receive_exit(supervisor_monitor)
  assert !process.is_alive(pool_pid)
  assert process.receive(events, 0) == Error(Nil)
}

pub fn supervisor_allows_pool_drain_deadline_test() {
  let closing = process.new_subject()
  let closed = process.new_subject()
  let pool =
    db_pool.new()
    |> db_pool.size(1)
    |> db_pool.on_open(fn() { Ok(reference.new()) })
    |> db_pool.on_close(fn(conn) {
      let release = process.new_subject()
      process.send(closing, CloseStarted(conn:, release:))
      let assert Ok(Nil) = process.receive(release, 10_000)
      process.send(closed, conn)
      Ok(Nil)
    })
  let #(pool, events) = collect_events(pool)
  let name = process.new_name("db_pool_test")
  let assert Ok(supervisor) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(db_pool.supervised(pool, name, 50))
    |> static_supervisor.start
  let assert Ok(pool_pid) = process.named(name)
  let pool_monitor = process.monitor(pool_pid)
  let supervisor_monitor = process.monitor(supervisor.pid)
  process.unlink(supervisor.pid)

  process.send_abnormal_exit(supervisor.pid, atom.create("shutdown"))
  let close = receive_close(closing)
  let assert db_pool.Exiting(_) = receive_event(events)

  assert process.receive(events, 6000) == Ok(db_pool.DrainTimedOut(1))
  assert receive_exit(pool_monitor) != process.Killed
  let _ = receive_exit(supervisor_monitor)
  assert process.receive(closed, 0) == Error(Nil)

  process.send(close.release, Nil)

  assert process.receive(closed, 1000) == Ok(close.conn)
  assert process.receive(events, 0) == Error(Nil)
}
