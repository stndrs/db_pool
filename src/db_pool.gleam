import db_pool/internal/codel.{type Codel}
import db_pool/internal/time
import gleam/bool
import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/erlang/reference
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/order
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/time/duration.{type Duration}

const reconnect_min_ms = 1000

const reconnect_max_ms = 30_000

const close_min_interval_ms = 1000

const exit_drain_timeout_ms = 5000

const supervisor_shutdown_buffer_ms = 1000

/// Errors that can occur when interacting with the pool.
///
/// - `ConnectionError(err)` wraps an error returned by the `on_open` or
///   `on_close` callback.
/// - `ConnectionTimeout` is returned when a checkout request times out
///   while waiting in the queue.
/// - `ConnectionUnavailable` is returned when the CoDel algorithm drops
///   a request due to sustained overload, or when the pool shuts down
///   while callers are waiting.
pub type PoolError(err) {
  ConnectionError(err)
  ConnectionTimeout
  ConnectionUnavailable
}

pub type Event(err) {
  OpenFailed(PoolError(err))
  CloseFailed(PoolError(err))
  CloseWorkerFailed(process.ExitReason)
  DrainTimedOut(unconfirmed_closes: Int)
  Exiting(process.ExitReason)
  UnexpectedCheckin
}

/// A `Pool` configuration. Holds the size of the pool and functions
/// for opening and closing connections.
pub opaque type Pool(conn, err) {
  Pool(
    size: Int,
    max_idle_connections: Option(Int),
    max_idle_time: Option(Int),
    queue_target: Int,
    queue_interval: Int,
    handle_open: fn() -> Result(conn, PoolError(err)),
    handle_close: fn(conn) -> Result(Nil, PoolError(err)),
    handle_event: fn(Event(err)) -> Nil,
  )
}

/// Returns a `Pool` that needs to be configured.
pub fn new() -> Pool(conn, err) {
  let handle_open = fn() { Error(ConnectionTimeout) }
  let handle_close = fn(_) { Ok(Nil) }

  Pool(
    size: 5,
    max_idle_connections: None,
    max_idle_time: None,
    queue_target: 50,
    queue_interval: 1000,
    handle_open:,
    handle_close:,
    handle_event: fn(_) { Nil },
  )
}

/// Sets the pool's capacity. Connections being opened or closed occupy
/// capacity alongside idle and checked-out connections. A closing connection
/// releases its slot when its worker reports or exits.
///
/// At startup the pool opens `size` connections unless `max_idle_connections`
/// configures a smaller initial idle set.
pub fn size(pool: Pool(conn, err), size: Int) -> Pool(conn, err) {
  // A pool must have at least one connection to be able to serve callers.
  Pool(..pool, size: int.max(size, 1))
}

/// Sets the maximum number of idle connections the pool holds. When set,
/// the pool becomes elastic. The pool's `size` becomes the ceiling for
/// the number of open connections. At pool startup, `max_idle_connections`
/// connections are eagerly opened.
///
/// If more connections than `max_idle_connections` are needed, extra
/// connections are opened, limited by `size`. Returning a connection closes
/// it if the idle set is already at `max_idle_connections`.
///
/// If this value is not set, the pool keeps `size` connections open.
pub fn max_idle_connections(
  pool: Pool(conn, err),
  num: Int,
) -> Pool(conn, err) {
  Pool(..pool, max_idle_connections: Some(int.max(num, 0)))
}

/// Sets the idle time limit in milliseconds. The pool sweeps idle connections
/// every `max(max_idle_time / 2, 1000)` milliseconds and starts closing those
/// beyond the limit. Limits below two seconds use a one-second sweep.
/// Scheduling and callback execution can delay close completion.
///
/// Closed connections are replaced only when pool demand requires them.
///
/// Defaults to disabled, and has a lower limit of 1 millisecond. If passed
/// 0 or negative, a value of 1 millisecond will be used.
pub fn max_idle_time(pool: Pool(conn, err), ms: Int) -> Pool(conn, err) {
  Pool(..pool, max_idle_time: Some(int.max(ms, 1)))
}

/// Sets the function used to open connections. Initial connections are opened
/// sequentially inside the pool process. Runtime opens run in temporary,
/// unlinked worker processes that exit after their results are accepted.
/// Callbacks must arrange resource ownership that survives the worker's exit.
/// A successful result the pool never accepts is closed if the pool exits.
pub fn on_open(
  pool: Pool(conn, err),
  handle_open: fn() -> Result(conn, err),
) -> Pool(conn, err) {
  let handle_open = fn() { handle_open() |> result.map_error(ConnectionError) }

  Pool(..pool, handle_open:)
}

/// Sets the `Pool`'s `on_close` function. The provided function is called when
/// a connection is discarded or exceeds an idle limit, when its owner dies or
/// its lease expires, or when the pool shuts down or exits.
///
/// Runtime closes run in monitored, unlinked workers. Each connection retains
/// its capacity slot until its worker reports or exits; a callback error or
/// worker crash does not confirm that the resource was closed. Startup failure
/// cleanup and cleanup of an unaccepted late open run in their current process.
pub fn on_close(
  pool: Pool(conn, err),
  handle_close: fn(conn) -> Result(Nil, err),
) -> Pool(conn, err) {
  let handle_close = fn(conn) {
    handle_close(conn) |> result.map_error(ConnectionError)
  }

  Pool(..pool, handle_close:)
}

/// Sets the CoDel queue target in milliseconds. This is the maximum
/// acceptable queue delay before the pool considers itself overloaded.
/// Defaults to 50ms.
pub fn queue_target(pool: Pool(conn, err), target: Int) -> Pool(conn, err) {
  Pool(..pool, queue_target: int.max(target, 0))
}

/// Sets the CoDel queue interval in milliseconds. This is the length
/// of each CoDel measurement interval. The pool evaluates queue health
/// at each interval boundary. Defaults to 1000ms.
pub fn queue_interval(pool: Pool(conn, err), interval: Int) -> Pool(conn, err) {
  // Clamp to a 1ms floor: a 0ms interval would busy-spin the poll loop and a
  // negative interval would crash `send_after` during initialisation.
  Pool(..pool, queue_interval: int.max(interval, 1))
}

pub fn on_event(
  pool: Pool(conn, err),
  handle_event: fn(Event(err)) -> Nil,
) -> Pool(conn, err) {
  Pool(..pool, handle_event:)
}

// --- Internal types ---

type Waiting(conn, err) {
  Waiting(
    caller: Pid,
    monitor: process.Monitor,
    client: Subject(Result(conn, err)),
    deadline: Duration,
  )
}

type Active(conn) {
  Active(
    conn: conn,
    monitor: process.Monitor,
    deadline_timer: process.Timer,
    checkout_id: reference.Reference,
    depth: Int,
  )
}

// An in-flight connection open. The pool monitors the opener process and
// carries the `backoff` to use if this open fails so retries keep their
// exponential schedule.
type Opener {
  Opener(monitor: process.Monitor, backoff: Duration)
}

// An idle connection paired with the instant at which it went idle. The idle
// list stays LIFO so hot connections are reused from the head and cold ones
// age at the tail.
type Idle(conn) {
  Idle(conn: conn, since: time.Instant)
}

// `Shutdown` carries the caller to reply to. The exit variants remember the
// termination reason so the pool stops the same way it would have.
type DrainMode(err) {
  DrainShutdown(client: Subject(Result(Nil, PoolError(err))))
  DrainExitNormal
  DrainExitKilled
  DrainExitAbnormal
}

type State(conn, err) {
  State(
    self: Subject(Message(conn, err)),
    pool: Pool(conn, err),
    current_size: Int,
    idle: List(Idle(conn)),
    active: Dict(Pid, Active(conn)),
    // In-flight opens, keyed by opener pid. `dict.size` is the pool's
    // `pending_opens`.
    openers: Dict(Pid, Opener),
    closers: Dict(Pid, process.Monitor),
    // The queue of waiting callers and the overload state governing it.
    codel: Codel(Waiting(conn, PoolError(err))),
    clock: time.Clock,
    draining: Option(DrainMode(err)),
  )
}

// The number of connections the pool keeps idle. Without an explicit
// `max_idle_connections` the pool is fixed-size and holds all `size`
// connections; with one it is capped by `size`.
fn max_idle(pool: Pool(conn, err)) -> Int {
  case pool.max_idle_connections {
    None -> pool.size
    Some(n) -> int.min(n, pool.size)
  }
}

/// Starts a connection pool and registers it under `name`. All
/// configured connections are opened eagerly during initialisation.
///
/// The `timeout` parameter is the maximum time in milliseconds allowed
/// for the actor to initialise (open all connections).
/// Initial open failure returns
/// `InitFailed("(db_pool) Failed to open pool connections")` and reports the
/// original typed error through `OpenFailed`.
///
/// The pool actor traps exits so it can perform cleanup when its
/// parent or linked processes terminate.
pub fn start(
  pool: Pool(conn, err),
  name: process.Name(Message(conn, err)),
  timeout: Int,
) -> Result(actor.Started(Subject(Message(conn, err))), actor.StartError) {
  let clock = time.clock()

  actor.new_with_initialiser(timeout, initialise_pool(_, pool, clock))
  |> actor.on_message(handle_message)
  |> actor.named(name)
  |> actor.start
}

/// Creates a `supervision.ChildSpecification` so the pool can be
/// added to an application's supervision tree.
///
/// `timeout` limits initialization. The supervisor's shutdown allowance is
/// `max(timeout, 6000)` milliseconds, giving the pool its five-second exit
/// drain plus one second of grace. The restart strategy is `Transient`.
pub fn supervised(
  pool: Pool(conn, err),
  name: process.Name(Message(conn, err)),
  timeout: Int,
) -> supervision.ChildSpecification(Subject(Message(conn, err))) {
  supervision.worker(fn() { start(pool, name, timeout) })
  |> supervision.timeout(int.max(
    timeout,
    exit_drain_timeout_ms + supervisor_shutdown_buffer_ms,
  ))
  |> supervision.restart(supervision.Transient)
}

pub opaque type Message(conn, err) {
  CheckOut(
    client: Subject(Result(conn, PoolError(err))),
    caller: Pid,
    timeout: Duration,
    deadline: Duration,
  )
  CheckIn(caller: Pid, conn: conn)
  Discard(caller: Pid, conn: conn)
  Timeout(key: Int, timeout: Duration)
  DeadlineExpired(caller: Pid, checkout_id: reference.Reference)
  Poll(last_queue_key: Int)
  PoolExit(process.ExitMessage)
  CallerDown(process.Down)
  // Delivered by an opener process with the outcome of a `handle_open`
  // call. `pid` identifies the opener so the pool can reconcile it against
  // its `openers` set. `backoff` is the retry delay to use on failure.
  OpenResult(
    pid: Pid,
    result: Result(conn, PoolError(err)),
    backoff: Duration,
    accepted: Subject(Nil),
  )
  Closed(pid: Pid, result: Result(Nil, PoolError(err)))
  // Fired by a retry timer after a failed open. Re-checks demand before
  // spawning a fresh opener.
  RetryOpen(backoff: Duration)
  // Fired by the periodic close timer when `max_idle_time` is set; closes
  // connections that have been idle past the limit.
  CloseIdle
  Shutdown(client: Subject(Result(Nil, PoolError(err))), timeout: Int)
  DrainDeadline
}

// Extra time in ms added to the pool-side timeout when making a
// `process.call`. The pool handles timeouts internally and replies
// before this buffer expires. If the pool actor is truly unreachable
// the caller panics after `timeout + client_timeout_buffer_ms`.
const client_timeout_buffer_ms = 5000

/// Checks out a connection from the pool.
///
/// The connection is associated with the calling process (`process.self()`).
/// The pool monitors this process and reclaims the connection if it crashes.
///
/// If a connection is available it is returned immediately. If all
/// connections are in use the caller is added to a FIFO queue and will
/// receive a connection when one becomes available, or a
/// `ConnectionTimeout` error after `timeout` milliseconds.
///
/// The `deadline` parameter sets the maximum time in milliseconds that
/// the connection may be held. If the caller has not checked in by then,
/// the pool removes the lease and starts closing the connection. The caller
/// must stop using it. Closing is asynchronous; a replacement is opened only
/// when demand and available capacity permit.
///
/// Re-entrant: calling `checkout` again from the same process returns
/// the already checked-out connection. The original deadline is
/// preserved — a second checkout cannot extend it.
///
/// Panics if the pool actor is unreachable.
pub fn checkout(
  pool: Subject(Message(conn, err)),
  timeout: Int,
  deadline: Int,
) -> Result(conn, PoolError(err)) {
  // The caller is always the calling process: `process.call` replies to it
  // anyway, and deriving it here keeps the monitor, re-entrancy key, and
  // reclaim logic attached to the right process.
  let caller = process.self()

  // Clamp so negative values can't crash the shared pool actor's internal
  // `send_after` calls (badarg) and take down every other caller.
  let timeout_ms = int.max(timeout, 0)
  let deadline_ms = int.max(deadline, 0)

  process.call(pool, timeout_ms + client_timeout_buffer_ms, CheckOut(
    _,
    caller:,
    timeout: duration.milliseconds(timeout_ms),
    deadline: duration.milliseconds(deadline_ms),
  ))
}

/// Returns a connection back to the pool.
///
/// Expects the `conn` value to be the same connection that was originally
/// checked out by the calling process. If the calling process has no active
/// connection, or holds a different connection, the checkin is ignored.
pub fn checkin(pool: Subject(Message(conn, err)), conn: conn) -> Nil {
  let caller = process.self()
  process.send(pool, CheckIn(caller:, conn:))
}

/// Discards a checked-out connection instead of returning it for reuse.
pub fn discard(pool: Subject(Message(conn, err)), conn: conn) -> Nil {
  let caller = process.self()
  process.send(pool, Discard(caller:, conn:))
}

/// Checks out a connection from the pool and passes it to the provided
/// callback function. The connection is automatically checked back in
/// after the callback function returns.
///
/// If the callback panics, the connection is not checked in immediately.
/// It is reclaimed when the caller process exits (via the pool's
/// monitor).
///
/// Panics if the pool actor is unreachable (crashed or shut down).
pub fn with_connection(
  pool: Subject(Message(conn, err)),
  timeout: Int,
  deadline: Int,
  next: fn(conn) -> t,
) -> Result(t, PoolError(err)) {
  let caller = process.self()

  // Clamp so negative values can't crash the shared pool actor's internal
  // `send_after` calls (badarg) and take down every other caller.
  let timeout_ms = int.max(timeout, 0)
  let deadline_ms = int.max(deadline, 0)

  process.call(pool, timeout_ms + client_timeout_buffer_ms, CheckOut(
    _,
    caller:,
    timeout: duration.milliseconds(timeout_ms),
    deadline: duration.milliseconds(deadline_ms),
  ))
  |> result.map(fn(conn) {
    let res = next(conn)

    process.send(pool, CheckIn(caller:, conn:))

    res
  })
}

/// Starts shutdown and waits for workers for up to `timeout` milliseconds.
///
/// All waiting callers in the queue are drained and sent a
/// `ConnectionUnavailable` error. Active (checked-out) connections
/// have their deadline timers and monitors removed. Active and idle
/// connections are closed by unlinked workers. The pool waits for outstanding
/// opens and closes, closing successful opens that arrive during draining.
/// New checkout and shutdown requests are rejected while draining.
///
/// If workers remain at the deadline, the pool stops waiting. `DrainTimedOut`
/// reports the number of closes still unconfirmed; outstanding opens alone do
/// not emit it. `Ok(Nil)` means shutdown finished, not that every connection
/// closed successfully. Existing workers may continue after the pool exits.
/// Negative timeouts are treated as zero.
///
/// Panics if the pool actor is unreachable or does not respond
/// within the timeout plus a 5000ms response buffer. Exit-triggered cleanup
/// uses a five-second drain timeout.
pub fn shutdown(
  pool: Subject(Message(conn, err)),
  timeout: Int,
) -> Result(Nil, PoolError(err)) {
  let timeout = int.max(timeout, 0)

  process.call(pool, timeout + client_timeout_buffer_ms, Shutdown(_, timeout))
}

// --- Actor initialisation ---

fn initialise_pool(
  self: Subject(Message(conn, err)),
  pool: Pool(conn, err),
  clock: time.Clock,
) -> Result(
  actor.Initialised(
    State(conn, err),
    Message(conn, err),
    Subject(Message(conn, err)),
  ),
  String,
) {
  process.trap_exits(True)

  let public_subject = self
  let self = process.new_subject()

  let selector =
    process.new_selector()
    |> process.select(self)
    |> process.select(public_subject)
    |> process.select_trapped_exits(PoolExit)
    |> process.select_monitors(CallerDown)

  let connections =
    connect(pool, max_idle(pool), [])
    |> result.map_error(fn(err) {
      pool.handle_event(OpenFailed(err))
      "(db_pool) Failed to open pool connections"
    })

  use conns <- result.map(connections)

  let now = time.now(clock)

  let codel =
    codel.new(
      duration.milliseconds(pool.queue_target),
      duration.milliseconds(pool.queue_interval),
      now,
    )

  // The poll is seeded with key 0 rather than a clock reading: queue keys come
  // from `erlang:unique_integer([monotonic])`, which starts near
  // -576460752303423488, so every key the VM issues is negative and the first
  // poll's `key <= last_key` test holds - the same branch the old nanosecond
  // seed produced. A key counter starting at 1 would flip that branch.
  let _poll_timer =
    process.send_after(self, pool.queue_interval, Poll(last_queue_key: 0))

  // Arm the idle-close sweep only when a limit is configured.
  pool.max_idle_time
  |> option.map(fn(ms) {
    let _close_timer =
      process.send_after(
        self,
        duration.to_milliseconds(close_interval(duration.milliseconds(ms))),
        CloseIdle,
      )

    Nil
  })
  |> option.unwrap(Nil)

  let idle = list.map(conns, fn(conn) { Idle(conn:, since: now) })

  let state =
    State(
      self:,
      pool:,
      current_size: max_idle(pool),
      idle:,
      active: dict.new(),
      openers: dict.new(),
      closers: dict.new(),
      codel:,
      clock:,
      draining: None,
    )

  actor.initialised(state)
  |> actor.selecting(selector)
  |> actor.returning(public_subject)
}

fn connect(
  pool: Pool(conn, err),
  count: Int,
  opened: List(conn),
) -> Result(List(conn), PoolError(err)) {
  case count {
    0 -> Ok(opened)
    _ -> {
      pool.handle_open()
      |> result.try(fn(conn) { connect(pool, count - 1, [conn, ..opened]) })
      |> result.map_error(fn(err) {
        list.each(opened, close_conn(pool, _))

        err
      })
    }
  }
}

fn handle_message(
  state: State(conn, err),
  msg: Message(conn, err),
) -> actor.Next(State(conn, err), Message(conn, err)) {
  case state.draining {
    Some(mode) -> handle_draining(state, mode, msg)
    None -> handle_running(state, msg)
  }
}

fn handle_running(
  state: State(conn, err),
  msg: Message(conn, err),
) -> actor.Next(State(conn, err), Message(conn, err)) {
  case msg {
    CheckIn(caller:, conn:) -> {
      let state = do_checkin(state, caller, conn)
      actor.continue(state)
    }
    Discard(caller:, conn:) -> {
      state
      |> do_discard(caller, conn)
      |> actor.continue
    }
    CheckOut(client:, caller:, timeout:, deadline:) -> {
      let state = {
        do_checkout(state, caller, client, deadline)
        |> result.lazy_unwrap(fn() {
          do_enqueue(state, caller, client, timeout, deadline)
        })
      }
      actor.continue(state)
    }
    Timeout(key:, timeout:) -> {
      let state = do_expire(state, key, timeout)
      actor.continue(state)
    }
    DeadlineExpired(caller:, checkout_id:) -> {
      state
      |> do_deadline_expired(caller, checkout_id)
      |> actor.continue
    }
    CallerDown(down) -> {
      state
      |> do_down(down)
      |> actor.continue
    }
    Poll(last_queue_key:) -> {
      state
      |> do_poll(last_queue_key)
      |> actor.continue
    }
    OpenResult(pid:, result:, backoff:, accepted:) -> {
      process.send(accepted, Nil)

      state
      |> do_open_result(pid, result, backoff)
      |> actor.continue
    }
    Closed(pid:, result:) -> {
      state
      |> do_closed(pid, result)
      |> actor.continue
    }
    RetryOpen(backoff:) -> {
      state
      |> do_retry_open(backoff)
      |> actor.continue
    }
    CloseIdle -> {
      state
      |> do_close_idle
      |> actor.continue
    }
    PoolExit(exit) -> {
      state.pool.handle_event(Exiting(exit.reason))
      let mode = exit_reason_to_drain_mode(exit.reason)

      begin_shutdown(state, mode, exit_drain_timeout_ms)
    }
    Shutdown(client:, timeout:) -> {
      begin_shutdown(state, DrainShutdown(client), timeout)
    }
    DrainDeadline -> actor.continue(state)
  }
}

fn exit_reason_to_drain_mode(reason: process.ExitReason) -> DrainMode(err) {
  case reason {
    process.Normal -> DrainExitNormal
    process.Killed -> DrainExitKilled
    process.Abnormal(_) -> DrainExitAbnormal
  }
}

fn begin_shutdown(
  state: State(conn, err),
  mode: DrainMode(err),
  timeout: Int,
) -> actor.Next(State(conn, err), Message(conn, err)) {
  let state =
    State(..state, draining: Some(mode))
    |> drain_queue
    |> close_each_active
    |> close_idle

  case dict.size(state.openers) > 0 || dict.size(state.closers) > 0 {
    True -> {
      let _ = process.send_after(state.self, timeout, DrainDeadline)
      actor.continue(state)
    }
    False -> finish_drain(mode)
  }
}

fn handle_draining(
  state: State(conn, err),
  mode: DrainMode(err),
  msg: Message(conn, err),
) -> actor.Next(State(conn, err), Message(conn, err)) {
  case msg {
    OpenResult(pid:, result:, accepted:, ..) -> {
      process.send(accepted, Nil)

      let state = drop_opener(state, pid)

      let state = case result {
        Ok(conn) -> {
          State(..state, current_size: state.current_size + 1)
          |> spawn_closer(conn)
        }
        Error(err) -> {
          state.pool.handle_event(OpenFailed(err))
          state
        }
      }

      state
      |> finish_or_continue_draining(mode)
    }
    CallerDown(down) -> {
      state
      |> do_down(down)
      |> finish_or_continue_draining(mode)
    }
    Closed(pid:, result:) -> {
      state
      |> do_closed(pid, result)
      |> finish_or_continue_draining(mode)
    }
    CheckOut(client:, ..) -> {
      actor.send(client, Error(ConnectionUnavailable))
      actor.continue(state)
    }
    Shutdown(client:, ..) -> {
      actor.send(client, Error(ConnectionUnavailable))
      actor.continue(state)
    }
    DrainDeadline -> {
      let unconfirmed_closes = dict.size(state.closers)

      case unconfirmed_closes > 0 {
        True -> state.pool.handle_event(DrainTimedOut(unconfirmed_closes))
        False -> Nil
      }

      finish_drain(mode)
    }
    // Checkin, Poll, Timeout, DeadlineExpired, RetryOpen, CloseIdle, PoolExit
    // do nothing while draining.
    _ -> actor.continue(state)
  }
}

// Drop an opener from the in-flight set.
fn drop_opener(state: State(conn, err), pid: Pid) -> State(conn, err) {
  dict.get(state.openers, pid)
  |> result.map(fn(opener) {
    process.demonitor_process(opener.monitor)

    State(..state, openers: dict.delete(state.openers, pid))
  })
  |> result.unwrap(state)
}

fn finish_or_continue_draining(
  state: State(conn, err),
  mode: DrainMode(err),
) -> actor.Next(State(conn, err), Message(conn, err)) {
  case dict.size(state.openers) > 0 || dict.size(state.closers) > 0 {
    True -> actor.continue(state)
    False -> finish_drain(mode)
  }
}

// Stop the pool the way the original shutdown/exit intended, replying to the
// shutdown caller if there was one.
fn finish_drain(
  mode: DrainMode(err),
) -> actor.Next(State(conn, err), Message(conn, err)) {
  case mode {
    DrainShutdown(client:) -> {
      actor.send(client, Ok(Nil))
      actor.stop()
    }

    DrainExitNormal -> actor.stop()
    DrainExitKilled -> actor.stop_abnormal("pool killed")
    DrainExitAbnormal -> actor.stop_abnormal("pool stopped abnormally")
  }
}

/// Try to check out a connection. Returns Ok(state) if served
/// (re-entrant checkout or idle conn available), Error(Nil) if the
/// caller should be enqueued.
fn do_checkout(
  state: State(conn, err),
  caller: Pid,
  client: Subject(Result(conn, PoolError(err))),
  deadline: Duration,
) -> Result(State(conn, err), Nil) {
  dict.get(state.active, caller)
  |> result.map(fn(active) {
    // Subsequent checkouts return the same connection. The original
    // deadline is preserved as callers cannot extend their deadline
    // by checking out again. A single process is limited to one
    // connection at a time. The checkout depth is tracked so the
    // connection is only released once every nested checkout has
    // checked in.
    let active = Active(..active, depth: active.depth + 1)
    let active_dict = dict.insert(state.active, caller, active)

    actor.send(client, Ok(active.conn))

    State(..state, active: active_dict)
  })
  |> result.lazy_or(fn() {
    case state.idle {
      [Idle(conn:, ..), ..rest] -> {
        let monitor = process.monitor(caller)
        let checkout_id = reference.new()

        let deadline_timer =
          process.send_after(
            state.self,
            duration.to_milliseconds(deadline),
            DeadlineExpired(caller, checkout_id),
          )

        let activated =
          Active(conn:, monitor:, deadline_timer:, checkout_id:, depth: 1)

        let active = dict.insert(state.active, caller, activated)

        actor.send(client, Ok(conn))

        Ok(State(..state, idle: rest, active:))
      }
      [] -> Error(Nil)
    }
  })
}

/// Called when a client returns a connection to the pool.
/// Cleans up monitoring/deadline, then either serves a waiter
/// via CoDel or returns the connection to idle.
fn do_checkin(
  state: State(conn, err),
  caller: Pid,
  conn: conn,
) -> State(conn, err) {
  dict.get(state.active, caller)
  |> result.map(fn(prev) {
    let return = fn() {
      case prev.depth > 1 {
        True -> {
          let active =
            state.active
            |> dict.insert(caller, Active(..prev, depth: prev.depth - 1))

          State(..state, active:)
        }
        False -> {
          let _ = process.cancel_timer(prev.deadline_timer)
          process.demonitor_process(prev.monitor)
          let active = dict.delete(state.active, caller)
          let state = State(..state, active:)

          let now = time.now(state.clock)
          codel_dequeue(state, now, prev.conn)
        }
      }
    }

    use <- bool.lazy_guard(when: prev.conn == conn, return:)

    state.pool.handle_event(UnexpectedCheckin)

    state
  })
  |> result.unwrap(state)
}

/// Called when a caller gives up a connection without returning it for reuse.
/// `close_active` closes it and only serves a waiter with its replacement, so
/// the discarded connection never re-enters the pool. Mismatched and stale
/// discards are ignored.
fn do_discard(
  state: State(conn, err),
  caller: Pid,
  conn: conn,
) -> State(conn, err) {
  dict.get(state.active, caller)
  |> result.map(fn(active) {
    use <- bool.guard(when: active.conn != conn, return: state)

    close_active(state, active, caller)
  })
  |> result.unwrap(state)
}

fn do_enqueue(
  state: State(conn, err),
  caller: Pid,
  client: Subject(Result(conn, PoolError(err))),
  timeout: Duration,
  deadline: Duration,
) -> State(conn, err) {
  let monitor = process.monitor(caller)
  let sent_at = time.now(state.clock)
  let waiting = Waiting(caller:, monitor:, client:, deadline:)

  // The queue counter is strictly unique, so `push` never fails on a key
  // collision here. We still pattern-match defensively rather than crash the
  // whole pool. On the impossible-Error path we drop this single caller with
  // `ConnectionUnavailable` and tear down its monitor instead of taking down
  // every connection and waiter.
  codel.push(state.codel, waiting, sent_at)
  |> result.map(fn(key) {
    let _timer =
      process.send_after(
        state.self,
        duration.to_milliseconds(timeout),
        Timeout(key, timeout),
      )

    // Grow to meet demand: one open per enqueue, bounded by the capacity
    // invariant so a burst of N waiters spawns at most enough opens to
    // reach `max_size`.
    case at_capacity(state) {
      True -> state
      False -> spawn_opener(state, duration.milliseconds(reconnect_min_ms))
    }
  })
  |> result.lazy_unwrap(fn() {
    actor.send(client, Error(ConnectionUnavailable))
    process.demonitor_process(monitor)
    state
  })
}

fn do_expire(
  state: State(conn, err),
  key: Int,
  timeout: Duration,
) -> State(conn, err) {
  codel.at(state.codel, key)
  |> result.map(fn(entry) {
    let codel.Entry(sent_at:, item: waiting) = entry

    let now = time.now(state.clock)
    let expires_at = time.advance(sent_at, by: timeout)

    let return = fn() {
      let remaining_ms =
        time.since(from: now, to: expires_at)
        |> duration.to_milliseconds
        |> int.max(1)

      let _timer =
        process.send_after(state.self, remaining_ms, Timeout(key, timeout))

      state
    }

    let not_expired = time.compare(now, expires_at) == order.Lt

    use <- bool.lazy_guard(when: not_expired, return:)

    codel.delete(state.codel, key)
    |> result.map(fn(_) {
      actor.send(waiting.client, Error(ConnectionTimeout))

      process.demonitor_process(waiting.monitor)

      state
    })
    |> result.unwrap(state)
  })
  |> result.unwrap(state)
}

// Called when a caller process dies while holding a connection or waiting.
// If the caller held an active connection, the connection is closed and
// replaced. If the caller was waiting in the queue, the entry is cleaned
// up lazily. `codel_dequeue` checks `process.is_alive` at dequeue time,
// and `do_expire` removes entries when their timeout fires.
fn do_caller_down(state: State(conn, err), pid: Pid) -> State(conn, err) {
  // DOWN can come from an opener we monitor as well as from a caller. An
  // opener that dies without delivering an `OpenResult` is a failed open.
  dict.get(state.openers, pid)
  |> result.map(fn(opener) {
    let openers = dict.delete(state.openers, pid)

    State(..state, openers:)
    |> retry_if_demand(opener.backoff)
  })
  |> result.lazy_or(fn() {
    use prev <- result.map(dict.get(state.active, pid))

    close_active(state, prev, pid)
  })
  |> result.unwrap(state)
}

// Called when a deadline timer fires. The connection is closed and the
// caller is removed from active, but the caller process is not killed
// or notified. The caller still holds a reference to the now-closed connection
// and will discover it is dead on their next operation. The deadline is
// a hard cutoff and the pool must reclaim connections from overrunning
// callers to stay healthy.
fn do_deadline_expired(
  state: State(conn, err),
  caller: Pid,
  checkout_id: reference.Reference,
) -> State(conn, err) {
  dict.get(state.active, caller)
  |> result.map(fn(active) {
    use <- bool.guard(active.checkout_id != checkout_id, return: state)

    close_active(state, active, caller)
  })
  |> result.unwrap(state)
}

fn close_active(
  state: State(conn, err),
  active: Active(conn),
  pid: Pid,
) -> State(conn, err) {
  let _ = process.cancel_timer(active.deadline_timer)

  process.demonitor_process(active.monitor)

  let active_dict = dict.delete(state.active, pid)

  State(..state, active: active_dict)
  |> spawn_closer(active.conn)
}

fn spawn_closer(state: State(conn, err), conn: conn) -> State(conn, err) {
  let pid =
    process.spawn_unlinked(fn() {
      let pid = process.self()
      let result = state.pool.handle_close(conn)

      process.send(state.self, Closed(pid:, result:))
    })

  let monitor = process.monitor(pid)
  let closers = dict.insert(state.closers, pid, monitor)

  State(..state, closers:)
}

fn do_closed(
  state: State(conn, err),
  pid: Pid,
  close_result: Result(Nil, PoolError(err)),
) -> State(conn, err) {
  dict.get(state.closers, pid)
  |> result.map(fn(monitor) {
    process.demonitor_process(monitor)

    case close_result {
      Ok(_) -> Nil
      Error(err) -> state.pool.handle_event(CloseFailed(err))
    }

    release_closer(state, pid)
  })
  |> result.unwrap(state)
}

fn release_closer(state: State(conn, err), pid: Pid) -> State(conn, err) {
  let closers = dict.delete(state.closers, pid)

  let state = State(..state, closers:, current_size: state.current_size - 1)

  case state.draining {
    None -> do_retry_open(state, duration.milliseconds(reconnect_min_ms))
    Some(_) -> state
  }
}

fn do_down(state: State(conn, err), down: process.Down) -> State(conn, err) {
  let assert process.ProcessDown(pid:, reason:, ..) = down

  case dict.has_key(state.closers, pid) {
    True -> {
      state.pool.handle_event(CloseWorkerFailed(reason))
      release_closer(state, pid)
    }
    False ->
      case state.draining {
        None -> do_caller_down(state, pid)
        Some(_) -> drop_opener(state, pid)
      }
  }
}

// --- Async connection opener ---

// True when opening another connection would breach the capacity ceiling.
fn at_capacity(state: State(conn, err)) -> Bool {
  state.current_size + dict.size(state.openers) >= state.pool.size
}

// True when at least one caller is waiting in the queue. Liveness of the
// head waiter is not checked here; dead waiters are closeed when served or
// when their timeout fires. This is only a demand heuristic.
fn queue_has_waiter(state: State(conn, err)) -> Bool {
  result.is_ok(codel.first(state.codel))
}

// Spawn a monitored opener process that runs `handle_open` off the actor
// loop and reports the outcome via `OpenResult`. `pending_opens` grows by
// one until the result or the opener's down signal is handled.
fn spawn_opener(
  state: State(conn, err),
  backoff: Duration,
) -> State(conn, err) {
  let self = state.self
  let pool_pid = process.self()

  let pid =
    process.spawn_unlinked(fn() {
      let unlinked = process.self()
      let monitor = process.monitor(pool_pid)
      let accepted = process.new_subject()
      let result = state.pool.handle_open()

      let opened = OpenResult(pid: unlinked, result:, backoff:, accepted:)

      process.send(self, opened)

      let accepted =
        process.new_selector()
        |> process.select_map(accepted, fn(_) { True })
        |> process.select_specific_monitor(monitor, fn(_) { False })
        |> process.selector_receive_forever

      process.demonitor_process(monitor)

      case accepted, result {
        False, Ok(conn) -> close_conn(state.pool, conn)
        _, _ -> Nil
      }
    })

  let monitor = process.monitor(pid)
  let openers = dict.insert(state.openers, pid, Opener(monitor:, backoff:))

  State(..state, openers:)
}

// After a failed open, retry only if demand still exists (a waiter queued
// and capacity available). Otherwise the failure is dropped; a later
// checkout starts a fresh open.
fn retry_if_demand(
  state: State(conn, err),
  backoff: Duration,
) -> State(conn, err) {
  case queue_has_waiter(state) && !at_capacity(state) {
    True -> schedule_retry(state, backoff)
    False -> Nil
  }

  state
}

fn close_conn(pool: Pool(conn, err), conn: conn) -> Nil {
  case pool.handle_close(conn) {
    Ok(_) -> Nil
    Error(err) -> pool.handle_event(CloseFailed(err))
  }
}

/// Handles the outcome of an in-flight open. The opener is reconciled by
/// pid: if it is unknown (already handled via its down signal) an `Ok`
/// connection is closed to avoid a leak and an `Error` is ignored.
fn do_open_result(
  state: State(conn, err),
  pid: Pid,
  open_result: Result(conn, PoolError(err)),
  backoff: Duration,
) -> State(conn, err) {
  dict.get(state.openers, pid)
  |> result.try(fn(opener) {
    // Flush drops any pending down signal for this opener.
    process.demonitor_process(opener.monitor)

    let openers = dict.delete(state.openers, pid)
    let state = State(..state, openers:)

    open_result
    |> result.map(fn(conn) {
      let now = time.now(state.clock)

      State(..state, current_size: state.current_size + 1)
      |> codel_dequeue(now, conn)
    })
    |> result.try_recover(fn(pool_error) {
      state.pool.handle_event(OpenFailed(pool_error))

      Ok(retry_if_demand(state, backoff))
    })
  })
  |> result.lazy_unwrap(fn() {
    open_result
    |> result.map(fn(conn) {
      State(..state, current_size: state.current_size + 1)
      |> spawn_closer(conn)
    })
    |> result.unwrap(state)
  })
}

// Fired by a retry timer. Re-checks demand and spawns a fresh opener if
// it still exists.
fn do_retry_open(
  state: State(conn, err),
  backoff: Duration,
) -> State(conn, err) {
  case queue_has_waiter(state) && !at_capacity(state) {
    True -> spawn_opener(state, backoff)
    False -> state
  }
}

fn schedule_retry(state: State(conn, err), backoff: Duration) -> Nil {
  let half_ms = duration.to_milliseconds(time.halve(backoff))
  let delay = half_ms + int.random(half_ms + 1)
  let next_backoff =
    time.min(time.double(backoff), duration.milliseconds(reconnect_max_ms))

  let _timer = process.send_after(state.self, delay, RetryOpen(next_backoff))

  Nil
}

// --- Idle closeing ---

// The close sweep interval for a given idle limit: half the limit, floored so
// the timer can never fire too aggressively. `max_idle_time` is non-negative
// here because the public `max_idle_time` setter clamps it to at least 1.
fn close_interval(max_idle_time: Duration) -> Duration {
  time.max(
    time.halve(max_idle_time),
    duration.milliseconds(close_min_interval_ms),
  )
}

fn do_close_idle(state: State(conn, err)) -> State(conn, err) {
  case state.pool.max_idle_time {
    None -> state
    Some(ms) -> {
      let now = time.now(state.clock)
      let max_idle = duration.milliseconds(ms)

      let #(expired, idle) =
        state.idle
        |> list.partition(fn(idle) {
          time.since(from: idle.since, to: now)
          |> duration.compare(max_idle)
          == order.Gt
        })

      let state =
        expired
        |> list.fold(State(..state, idle:), fn(state, idle) {
          spawn_closer(state, idle.conn)
        })

      let _close_timer =
        process.send_after(
          state.self,
          duration.to_milliseconds(close_interval(max_idle)),
          CloseIdle,
        )

      state
    }
  }
}

// --- Serving waiters ---

// Hands a connection to the next waiter CoDel selects, closing out any waiters
// it sheds on the way. A waiter whose caller has died is skipped and the
// algorithm is asked again.
fn codel_dequeue(
  state: State(conn, err),
  now: time.Instant,
  conn: conn,
) -> State(conn, err) {
  let #(c, outcome) = codel.dequeue(state.codel, now)
  let state = State(..state, codel: c)

  case outcome {
    codel.Serve(item: waiting, dropped:) -> {
      list.each(dropped, drop_waiter)

      case process.is_alive(waiting.caller) {
        True -> serve_waiter(state, waiting, conn)
        False -> {
          process.demonitor_process(waiting.monitor)

          codel_dequeue(state, time.now(state.clock), conn)
        }
      }
    }
    codel.Empty(dropped:) -> {
      list.each(dropped, drop_waiter)

      push_idle(state, now, conn)
    }
  }
}

fn push_idle(
  state: State(conn, err),
  now: time.Instant,
  conn: conn,
) -> State(conn, err) {
  case list.length(state.idle) >= max_idle(state.pool) {
    True -> spawn_closer(state, conn)
    False -> {
      State(..state, idle: [Idle(conn:, since: now), ..state.idle])
    }
  }
}

fn serve_waiter(
  state: State(conn, err),
  waiting: Waiting(conn, PoolError(err)),
  conn: conn,
) -> State(conn, err) {
  let checkout_id = reference.new()

  let deadline_timer =
    process.send_after(
      state.self,
      duration.to_milliseconds(waiting.deadline),
      DeadlineExpired(waiting.caller, checkout_id),
    )

  let activated =
    Active(
      conn:,
      monitor: waiting.monitor,
      deadline_timer:,
      checkout_id:,
      depth: 1,
    )

  let active = dict.insert(state.active, waiting.caller, activated)

  process.send(waiting.client, Ok(conn))

  State(..state, active:)
}

// --- CoDel polling ---

fn do_poll(state: State(conn, err), last_queue_key: Int) -> State(conn, err) {
  let now = time.now(state.clock)

  let #(c, polled) = codel.poll(state.codel, now, last_queue_key)
  let codel.Polled(dropped:, last_key:) = polled

  list.each(dropped, drop_waiter)

  start_poll(State(..state, codel: c), last_key)
}

fn start_poll(
  state: State(conn, err),
  last_queue_key: Int,
) -> State(conn, err) {
  let _timer =
    process.send_after(
      state.self,
      state.pool.queue_interval,
      Poll(last_queue_key:),
    )

  state
}

// --- Helpers ---

fn drop_waiter(waiting: Waiting(conn, PoolError(err))) -> Nil {
  actor.send(waiting.client, Error(ConnectionUnavailable))

  process.demonitor_process(waiting.monitor)
}

fn drain_queue(state: State(conn, err)) -> State(conn, err) {
  codel.pop_all(state.codel)
  |> list.each(drop_waiter)

  state
}

fn close_each_active(state: State(conn, err)) -> State(conn, err) {
  state.active
  |> dict.fold(State(..state, active: dict.new()), fn(state, _pid, active) {
    let _ = process.cancel_timer(active.deadline_timer)

    process.demonitor_process(active.monitor)

    spawn_closer(state, active.conn)
  })
}

fn close_idle(state: State(conn, err)) -> State(conn, err) {
  state.idle
  |> list.fold(State(..state, idle: []), fn(state, idle) {
    spawn_closer(state, idle.conn)
  })
}
