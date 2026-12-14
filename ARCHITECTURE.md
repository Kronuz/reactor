# Architecture

How the runtime is put together, and the path a connection takes from a listening
port to a Session coroutine. Read `README.md` first for the shape and the rationale;
this is the map.

![reactor: one port feeds N reactors, each a thread running its session coroutines behind an admission gate](docs/reactor.svg)

<!-- Source: docs/reactor.d2; the render command is in its header. -->

## Dependencies

Just **[asio](https://think-async.com/Asio/)** (standalone, `ASIO_STANDALONE`), pulled
in by CMake `FetchContent`; otherwise header-only and standard-library only. The
protocol/session, logging, and any application state are supplied *above* the runtime,
not depended on here (see [What lives above](#what-lives-above-not-here)).

## One layer, one job

The library's two transports — `reactor.h` (TCP) and `reactor_udp.h` (UDP) — draw one
seam: the **runtime** below, the **protocol** above. Everything here is transport
mechanics — loops, threads, acceptors/sockets, admission, shutdown. Nothing here knows a
wire format.

```
      protocol:  Session = task<void>(socket, Reactor&, SessionContext) -- TCP: you write this
                 Datagram = void(string_view, udp::endpoint)    -- UDP: you write this
     ------------------------------ the seam --------------------------------
  runtime   TcpServer     N reactors on N threads, one port, a Session per connection
            UdpServer     one reactor, one bound UDP socket, a Datagram per packet
            Reactor       one io_context (one thread) + admission gate + abortables
            AdmissionGate bounded admission (shed when full), leases
            Abortable     something shutdown must release; abort() then force()
            BindOptions   TCP: address / reuse_port / tcp_nodelay / backlog
            UdpOptions    UDP: reuse_addr/port, multicast group/interface/loop/ttl, buffers
            detail::accept_loop / shared_accept_loop   the two bind strategies
```

The two transports share `Reactor` (the io_context + gate + intrusive abortable list)
and the accept-close→abort→stop→join shutdown; they differ only in the connection model — TCP accepts
and spawns a Session coroutine per connection, UDP runs one receive loop and calls the
Datagram handler per packet. UDP has no accept and no per-connection state, so its
`UdpServer` is a single reactor (a gossip protocol is single-threaded); it exposes `io()`
so the protocol's own timers run on that same loop.

## Runtime: shared-nothing reactors

A `TcpServer` runs **N `io_context`s on N threads** — thread-per-core, no shared
state between them, no global lock, no cross-core bounce. Each `Reactor` also owns a
bounded admission gate and the list of abortables to release at shutdown.

```
  TcpServer(reactors=4, admission_limit=256, session)
    Reactor 0  [ io_context | thread ]  + gate  + abortables
    Reactor 1  [ io_context | thread ]  + gate  + abortables
    Reactor 2  [ io_context | thread ]  + gate  + abortables
    Reactor 3  [ io_context | thread ]  + gate  + abortables
```

A reactor's `io_context` is constructed with a concurrency hint of `1` (a single
thread runs it), which lets Asio skip internal locking on the per-reactor loop.

## Timers: one wheel, one Asio timer per loop

A reactor's `task::asio_scheduler` owns one `wheel::timer_wheel` (Kronuz/wheel) and one
`asio::steady_timer`. Every timer the loop runs is an entry on that wheel, armed and cancelled
only through the scheduler's `arm` and `cancel` on the loop thread: a `task::deadline`, the
accept loop's retry pause (`detail::WheelSleep`), the lag probe. The one Asio timer wakes the
loop at the wheel's `next()`, the end of the earliest occupied 1 ms slot, and re-sets itself
there after each wake, so the loop holds one kernel timer however many entries wait.

```
  entries (deadline, accept retry, lag probe) --arm--> wheel --next()--> one asio::steady_timer
                                                         ^                          |
                                                         +---- expire(now) <-- wake on the loop
```

The lag probe rides that timer instead of owning one. The wake it reads is the wake every entry
waits for, so its lateness is the lateness any timer sees. The probe aims at a whole tick, where
the scheduler sets the Asio timer for its entry, and records `now - tick`, so the wheel's 1 ms
rounding is not counted as lag and an idle loop adds no timer for it (`reactor_lag.h`).

Periodic work is a task, not a timer object: a coroutine on the loop that awaits the next
deadline, so a stop request is a cancel token and teardown is the scheduler's.

## Binding N reactors to one port

Two modes, chosen automatically in `start()`:

- **`SO_REUSEPORT` (Linux), `detail::accept_loop`.** Each reactor binds *its own*
  acceptor on the same port; the kernel load-balances incoming connections across
  them. No shared acceptor, no funnel. The fast path — opt in with
  `BindOptions::reuse_port = true`.

- **Portable shared acceptor, `detail::shared_accept_loop`.** One acceptor (on
  reactor 0's loop) binds the port once and accepts each connection *directly onto*
  a target reactor's `io_context`, round-robin. Only the cheap accept funnels; the
  connection's actual work shards across all reactors. This is the default, and the
  only option on macOS/BSD, which reject a second same-port bind without
  `SO_REUSEPORT`.

The choice: `shared = !reuse_port && reactors > 1`. A single reactor, or
`reuse_port` on Linux, takes the per-reactor acceptor path.

Both paths open the acceptor through `detail::open_acceptor`: a bind to the v6 wildcard
(`::`) clears `IPV6_V6ONLY` before bind, so it is dual-stack on every OS (IPv4 clients
arrive as v4-mapped peers), including FreeBSD, whose default is on. A specific v6 address
keeps the OS default.

### The idle-reactor work guard

In shared-acceptor mode the acceptor lives on reactor 0, so reactors 1..N-1 have no
pending work when their threads start — and `io_context::run()` returns immediately
when it runs out of work. Each reactor gets an `executor_work_guard` before its
thread starts, so `run()` blocks until `stop()` clears the guards, rather than the
thread falling through and exiting before the first connection is ever routed to it.

## A connection's life

```
  client connects
      -> acceptor accepts (per-reactor, or shared -> round-robin onto reactor r)
      -> task::spawn( session(socket, r, {accepted_at, stop}) )  on r's scheduler
      -> your Session coroutine runs the whole connection:
             read bytes ... co_await whatever it must wait for ... write ...
             keep-alive loop ... co_return on EOF/close
```

The Session owns the connection start to finish. Framing, parsing, dispatch,
back-pressure, keep-alive — all yours. The runtime only accepted the socket and
picked the reactor.

## Admission: nothing runs off the loop

Blocking or CPU-heavy work must not run on a reactor thread: it would stall every
other connection on that loop. The runtime has no worker pool. A Session that must
wait suspends its coroutine, and a host that has work for a device runs it in its own
pool and resumes the coroutine on the loop.

`AdmissionGate` bounds how many requests a reactor holds at once. `gate().enter()`
returns a move-only lease, or an empty one when the reactor is full, which is the
"busy" signal: the Session answers with whatever its protocol uses (an HTTP 503, a
NAK, a drop) instead of letting a backlog grow without limit. `try_enter()`/`leave()`
are the unscoped form, and `rejected` counts the refusals. A limit of 0 admits
everything and still counts.

## Shutdown: close, wait, cancel, force, stop, join

The hard part of any server runtime. A request can be parked deep in a `co_await`,
and simply stopping the `io_context` would strand it and hang the join. So `stop()`
runs a strict order, each part also a call (`stop_accepting()`, `cancel_requests()`) that is
idempotent and skipped when already run:

```
  stop():
    1. close and reap accepts on their owner loops -- a new connection is refused; sockets stay alive
    2. reactor.abort_all()   for every reactor  -- on each loop: abort() every tracked Abortable
    3. wait for the sessions, up to the grace      -- a read ends at abort(); a write may finish
    4. reactor.force_all()   if any are left       -- force() shuts each session's connection down
    5. wait for the sessions, up to the grace      -- each ends once its socket wait ends
    6. clear work guards                           -- idle reactors may now drain
    7. io.stop() for every reactor, then thread.join() for every thread
```

Anything a Session can wait on registers with `Reactor::track(a)` as an `Abortable`;
step 2 calls its `abort()`, which requests: the wait ends at its next checkpoint, and a
write is left to finish. Step 4's `force()` is the second stage: it releases the
resource a write is blocked on, and each session's own control shuts its connection down
(`shutdown(2)` on the accepted descriptor, while it still names that peer), which ends any
wait on the socket that does not take the token. `stop()` returns within twice the grace
(`set_shutdown_grace`, 5 s by default) plus the time to stop and join the loops; a session
still running then (one waiting on another server's loop) stays suspended until
`destroy_roots()` destroys it.

A server that lets requests finish first runs `stop_accepting()`, `wait_requests(token)` (blocks
until every reactor's gate is at zero, or the token), `cancel_requests()`, then `stop()`; `stop()`
alone cancels requests in flight at once. `reactor::raise_open_files` and `reactor::tls::server_context`
/ `seconds_to_expiry` serve a server's main (docs/API.md).

`stop()` is the first of task's four teardown phases. `close()` closes every reactor's
`task::asio_scheduler` (what is posted to it is dropped, what is spawned on it is destroyed
unrun), and `destroy_roots()` destroys the tasks still suspended on them, with every
`io_context` alive; then the destructors destroy each scheduler and its loop. Each phase is
idempotent and runs the earlier phases not yet run, so the calls are safe in any order; the
destructor runs any not yet run. A process with several servers, pools or
loops that tasks may be suspended on runs each phase on all of them before the next: a task
on one server's scheduler may sit on another's timer, and destroying it needs both alive.

The list is intrusive (two pointers in the `Abortable`), so `track` and `untrack` are
O(1) with no allocation and no lock, and are made on the reactor's loop. `abort_all()`
and `force_all()` called from another thread post their walk to the loop and return
after it, because an Abortable's owner lives on that loop; a host that drives a loop
on its own thread brackets the thread with `claim_loop()`/`release_loop()` so the walk
is posted rather than run on the caller; when the loop's last thread leaves `run()` before the
posted walk runs, the caller runs it. `abort()` may run `untrack` on any node. Tracking after the abort walk aborts at once, and after
the force walk forces at once, so a request that starts late in shutdown cannot wait on a peer forever. The destructor calls `destroy_roots()`, which runs `stop()` and `close()` first if they have not run, so a `TcpServer`
going out of scope tears down cleanly on its own.

## UDP: the connectionless path (`reactor_udp.h`)

`UdpServer` reuses `Reactor` but replaces accept-and-Session with bind-and-receive:

```
  UdpServer(on_datagram)  ->  one Reactor (io_context + thread)
      start(port):
        open + set options (reuse_addr/port, SND/RCV buffers)
        if multicast:  enable_loopback, ttl, outbound_interface (IP_MULTICAST_IF)
        bind(port)                 -- THROWS on failure (the app decides what that means)
        if multicast:  join_group(group[, interface])   -- and remember group:port for send()
        spawn(receive_loop)        -- async_receive_from -> on_datagram(bytes, from), forever;
                                      a handler throw goes to L_EXC and the loop continues
        run() on the thread
      send(data)      -> send_to(data, group:port)
      send_to(d, ep)  -> one datagram to ep
      stop()          -> abort_all -> io.stop() -> join  (same order as TCP)
      close()         -> the scheduler drops what is posted to it
      destroy_roots() -> the suspended receive loop is destroyed
```

Two things are load-bearing and specific to UDP:

- **The datagram handler and the protocol's timers share one thread.** A gossip/Raft
  protocol keeps a lot of state (terms, votes, peer tables) that a single loop mutates
  without locks. So `UdpServer` is deliberately one reactor, and it exposes `io()` so the
  protocol schedules its `steady_timer`s and cross-thread `post`s onto that *same* loop —
  the receive and the timers never race. `send()`/`send_to()` may be called from any
  thread (UDP send and receive are independent directions), but a strict-ordering
  protocol posts its sends onto `io()` too.
- **Multicast interface selection.** Sending to a group uses the OS's default-route
  interface unless `multicast_interface` pins `IP_MULTICAST_IF`; a VPN/utun default route
  frequently can't carry multicast, so pinning the loopback interface keeps a one-host
  cluster's gossip self-contained. The join uses the same interface. `INADDR_ANY` (the
  default) matches the classic transport.

## Thread names and hooks (`reactor_trace.h`)

Each loop thread names itself as it starts: `REACTOR_THREAD_NAME_PREFIX` (`"reactor-"` by default) plus the loop's index for a `TcpServer` (`reactor-0`), plus `udp` for a `UdpServer`, cut to the platform limit (15 characters on Linux; macOS can name only the calling thread, so the thread does it). Without it a thread inherits its creator's name on Linux. `REACTOR_THREAD_REGISTER(pthread, name)` then fires so a host can register the thread with a crash handler, and `REACTOR_THREAD_UNREGISTER()` fires as the thread exits. All three macros mirror workpool's `WORKPOOL_THREAD_*` and are `#ifndef`-guarded: define them in the header `REACTOR_TRACE_HEADER` names, target-wide, alongside `L_EXC`.

## What lives above (not here)

The protocol. Message enums and a dispatch switch, framing (`[type][len][payload]`
vs an HTTP request line vs a UDP datagram header), file streaming, keep-alive
policy, the parser and writer — every bit of that is the Session's. This library is
deliberately the part that is identical across all of them.

Owned accept control records exist before loop threads start. Their completion callbacks retire the acceptor on its owning loop before signaling the stop barrier. A stopping latch prevents another accept iteration or delivery of an accept observed after shutdown. Every reactor remains alive until all controls complete, including early startup and bind failure. `stop()` is an external lifecycle operation; calling it from a reactor thread would deadlock its own completion barrier. Late registered Abortables are released immediately, with callbacks outside the registry lock.

TCP `start(port)` now waits for every selected acceptor to bind and listen. Bind/listen failures propagate to the lifecycle caller after original accepts and sessions retire. This corrects the previous asynchronous readiness behavior: callers no longer need listener retries after a successful start, and must handle startup exceptions for occupied or invalid endpoints. The Session signature and constructor APIs remain unchanged.

TCP connection admission now has an optional global bound set with `set_connection_limit(maximum)` before startup; zero keeps the existing unlimited behavior. A move-only lease is acquired on the accepting executor before posting a session to its destination, and original session retirement refunds it exactly once. `connection_stats()` reports active leases, high-water occupancy and saturating accepted/rejected counters. The bound covers queued and running sessions; at most one extra socket per active acceptor can be in an accept completion before admission, in addition to the kernel listen backlog. No protocol allocation or rejection reply is needed for excess sockets.

There is one `Session` type and one constructor, `TcpServer(reactors, admission_limit, session, maximum_connections = 0)`; `SessionContext::accepted_at` carries the accept-completion timestamp so protocol deadlines can include destination queue time. Shutdown retains the lease through original serving IO. The blocked-destination and shared/reuse-port flood tests qualify queued admission and exact refunds.

## Callback exceptions on the UDP owner loop

The UDP owner catches exceptions escaping posted and timer callbacks, reports through the existing `L_EXC` seam and resumes `io_context::run()` without restarting a stopped context. A throwing diagnostic hook cannot terminate that owner. Explicit stop remains terminal. Datagram-handler isolation and receive-error behavior are unchanged.

Caller-owned event loops still receive callback exceptions and choose their own handling. Signal callbacks retain their existing coalescing contract; protocols must arrange another wake when an exception leaves queued work.
