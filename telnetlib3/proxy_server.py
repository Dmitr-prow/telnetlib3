"""Listen for and manage independent Telnet relay sessions."""

# std imports
import os
import json
import math
import random
import socket
import asyncio
import logging
from enum import Enum, auto
from typing import Any, Set, Dict, Tuple, Literal, Optional, Sequence, cast

# local
from .proxy import _ABORT_GRACE, Upstream, TCPAddress, TelnetProxy, _RelayEvent, _RelayProtocol

__all__ = ("ProxyServer",)

logger = logging.getLogger(__name__)


class _ServerState(Enum):
    NEW = auto()
    STARTING = auto()
    SERVING = auto()
    CLOSING = auto()
    CLOSED = auto()


def _validate_port(port: int, minimum: int) -> None:
    # Accept only plain integers, not bool or other int subclasses.
    # pylint: disable-next=unidiomatic-typecheck
    if type(port) is not int or not minimum <= port <= 65535:
        raise ValueError(f"Port must be an integer in {minimum}..65535")


def _validate_timeout(value: float) -> None:
    try:
        if type(value) in (int, float) and math.isfinite(value) and value > 0:
            return
    except OverflowError:
        pass
    raise ValueError("Timeouts must be finite, positive numbers")


async def _bind_tcp_listeners(host: str, port: int, backlog: int) -> Tuple[socket.socket, ...]:
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE)
    listeners = []
    try:
        for family, socktype, proto, _, address in dict.fromkeys(addresses):
            listener = socket.socket(family, socktype, proto)
            listeners.append(listener)
            if os.name == "posix":
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6 and hasattr(socket, "IPV6_V6ONLY"):
                listener.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            listener.setblocking(False)
            listener.bind(address)
            listener.listen(backlog)
        if not listeners:
            raise OSError("No TCP addresses available for proxy listener")
        return tuple(listeners)
    except BaseException:
        for listener in listeners:
            listener.close()
        raise


def _stop_tcp_accept(
    listener: socket.socket, task: asyncio.Task[None], accepting: Set[socket.socket]
) -> None:
    if listener not in accepting:
        listener.close()
        return

    def cancel_accept() -> None:
        if listener in accepting:
            task.cancel()
        listener.close()

    loop = asyncio.get_running_loop()
    try:
        loop.remove_reader(listener.fileno())
    except NotImplementedError:
        # Proactor dispatches completed IOCP accepts before due timers.
        loop.call_later(0, cancel_accept)
    else:
        # The reader is disabled; let an already queued result reach its owner.
        loop.call_soon(cancel_accept)


class ProxyServer:
    """Manage a TCP listener and one independent relay session per admitted client."""

    def __init__(
        self,
        *,
        upstreams: Sequence[Upstream],
        host: str = "127.0.0.1",
        port: int = 6023,
        backup_upstreams: Sequence[Upstream] = (),
        load_balance: Literal["round_robin", "random"] = "round_robin",
        max_sessions: int = 100,
        connect_timeout: float = 10.0,
        close_timeout: float = 5.0,
        half_close_timeout: float = 30.0,
        stats_interval: Optional[float] = None,
    ) -> None:
        """Validate configuration without opening sockets or binding to an event loop."""
        self._upstreams = tuple(upstreams)
        self._backups = tuple(backup_upstreams)
        if not isinstance(host, str) or not host.strip():
            raise ValueError("Listener host must be nonempty")
        _validate_port(port, 0)
        if not self._upstreams:
            raise ValueError("At least one primary upstream is required")
        endpoints = self._upstreams + self._backups
        for endpoint in endpoints:
            if (
                not isinstance(endpoint, tuple)
                or len(endpoint) != 2
                or not isinstance(endpoint[0], str)
                or not endpoint[0].strip()
            ):
                raise ValueError("An upstream must be a (host, port) tuple with a nonempty host")
            _validate_port(endpoint[1], 1)
        if len(set(endpoints)) != len(endpoints):
            raise ValueError("Duplicate upstream address")
        if load_balance not in ("round_robin", "random"):
            raise ValueError("Unknown load balancing strategy")
        # As for ports, only a plain integer is valid.
        # pylint: disable-next=unidiomatic-typecheck
        if type(max_sessions) is not int or max_sessions <= 0:
            raise ValueError("max_sessions must be a positive integer")
        for timeout in (connect_timeout, close_timeout, half_close_timeout):
            _validate_timeout(timeout)
        if stats_interval is not None:
            _validate_timeout(stats_interval)

        self._host, self._port = host, port
        self._load_balance = load_balance
        self._max_sessions = max_sessions
        self._connect_timeout = connect_timeout
        self._close_timeout = close_timeout
        self._half_close_timeout = half_close_timeout
        self._stats_interval = stats_interval
        self._stats_timer: Optional[asyncio.TimerHandle] = None
        self._completed = 0
        self._completed_lifetime = 0.0
        self._completed_bytes = [0, 0]
        self._completed_setup_errors = 0
        self._attempt_counts = dict.fromkeys(("succeeded", "failed", "cancelled"), 0)
        self._attempt_latency = dict.fromkeys(self._attempt_counts, 0.0)
        self._rejected = {"limit": 0, "not_serving": 0}
        self._next_session_id = 1
        self._next_upstream = 0
        self._state = _ServerState.NEW
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        # Allocated on the owning event loop by _bind().
        self._started: asyncio.Future[bool]
        self._closed: asyncio.Future[None]
        self._close_within_budget: asyncio.Future[bool]
        self._changed: asyncio.Event
        self._start_task: Optional[asyncio.Task[None]] = None
        self._start_error: Optional[BaseException] = None
        self._cleanup_task: Optional[asyncio.Task[None]] = None
        self._accept_tasks: Dict[socket.socket, asyncio.Task[None]] = {}
        self._accepting: Set[socket.socket] = set()
        self._pending: Dict[_RelayProtocol, Optional[asyncio.Transport]] = {}
        self._reservations: Set[_RelayProtocol] = set()
        self._sessions: Dict[str, TelnetProxy] = {}
        self._aborting = False

    def _bind(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
            self._started = loop.create_future()
            self._closed = loop.create_future()
            self._close_within_budget = loop.create_future()
            self._changed = asyncio.Event()
        elif self._loop is not loop:
            raise RuntimeError("Proxy server belongs to a different event loop")
        return loop

    def _check_loop(self) -> None:
        if self._loop is not None and asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Proxy server belongs to a different event loop")

    async def start(self) -> None:
        """Start the listener once and begin admitting clients."""
        loop = self._bind()
        if self._state is not _ServerState.NEW:
            raise RuntimeError("Proxy server cannot be started again")
        self._state = _ServerState.STARTING
        self._start_task = loop.create_task(self._start_listener())
        self._start_task.add_done_callback(self._startup_finished)
        try:
            started = await asyncio.shield(self._started)
        except asyncio.CancelledError:
            self.close()
            raise
        if not started:
            if self._start_error is not None:
                raise self._start_error
            raise RuntimeError("Proxy server closed during startup")

    async def _start_listener(self) -> None:
        # Publish the start task before allocating a listener, even with eager execution.
        await asyncio.sleep(0)
        if self._state is not _ServerState.STARTING:
            return
        loop = asyncio.get_running_loop()
        listeners = await self._bind_listeners()
        if self._state is not _ServerState.STARTING:
            for listener in listeners:
                listener.close()
            return
        try:
            for listener in listeners:
                task = loop.create_task(self._accept_clients(listener))
                self._accept_tasks[listener] = task
                task.add_done_callback(
                    lambda task, listener=listener: self._accept_finished(listener, task)
                )
        except BaseException:
            for listener in listeners:
                if listener not in self._accept_tasks:
                    listener.close()
            raise
        self._state = _ServerState.SERVING
        self._started.set_result(True)
        if self._stats_interval is not None:
            self._stats_timer = loop.call_later(self._stats_interval, self._log_stats)

    async def _bind_listeners(self) -> Tuple[socket.socket, ...]:
        return await _bind_tcp_listeners(self._host, self._port, 100)

    async def _accept_clients(self, listener: socket.socket) -> None:
        # Publish the task before it can accept a socket.
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        while self._state is _ServerState.SERVING:
            self._accepting.add(listener)
            try:
                conn, _ = await loop.sock_accept(listener)
            finally:
                self._accepting.discard(listener)
            if self._state is not _ServerState.SERVING:
                self._rejected["not_serving"] += 1
                conn.close()
                return
            await self._attach_client(conn)

    async def _attach_client(self, conn: socket.socket) -> None:
        protocol = None
        try:
            protocol = self._make_client()
            await asyncio.get_running_loop().connect_accepted_socket(lambda: protocol, conn)
        except BaseException as exc:
            if protocol is None or protocol.transport is None:
                conn.close()
                if protocol is not None:
                    self._discard_pending(protocol)
            else:
                self._close_pending(protocol.transport)
            if not isinstance(exc, OSError):
                raise
            logger.warning("Cannot attach accepted proxy socket (%s)", type(exc).__name__)

    def _accept_finished(self, listener: socket.socket, task: asyncio.Task[None]) -> None:
        listener.close()
        del self._accept_tasks[listener]
        error = None if task.cancelled() else task.exception()
        if error is not None:
            logger.warning("Proxy accept failed (%s)", type(error).__name__)
        if self._state is _ServerState.SERVING:
            self.close()
        self._resource_finished()

    def _startup_finished(self, task: asyncio.Task[None]) -> None:
        error = asyncio.CancelledError() if task.cancelled() else task.exception()
        if self._state is _ServerState.STARTING:
            self._start_error = error
            self.close()
            return
        if self._state is _ServerState.CLOSING:
            self._resource_finished()

    def is_serving(self) -> bool:
        """Return whether the server is admitting clients."""
        self._check_loop()
        return self._state is _ServerState.SERVING

    @property
    def addresses(self) -> Tuple[TCPAddress, ...]:
        """Return the bound socket addresses while the server is listening."""
        if not self.is_serving():
            return ()
        return tuple(cast(TCPAddress, sock.getsockname()) for sock in self._accept_tasks)

    def get_sessions(self) -> Tuple[TelnetProxy, ...]:
        """Return a snapshot of admitted sessions, including sessions still closing."""
        self._check_loop()
        return tuple(self._sessions.values())

    def get_stats(self) -> Dict[str, Any]:
        """Return a detached, JSON-compatible snapshot in the server's event loop."""
        self._check_loop()
        now = self._loop.time() if self._loop is not None else 0.0
        sent, received = self._completed_bytes
        completed = self._completed
        lifetime = self._completed_lifetime
        setup_errors = self._completed_setup_errors
        live = []
        for session in self._sessions.values():
            to_upstream, to_client = session._bytes_forwarded
            sent += to_upstream
            received += to_client
            setup_errors += session._setup_failed
            closed = session._closed_at
            if closed is not None:
                # The close notification may not yet have moved this session to the totals.
                completed += 1
                lifetime += closed - session._admitted_at
            else:
                live.append(
                    {
                        "id": session.session_id,
                        "lifetime_seconds": now - session._admitted_at,
                        "bytes": {
                            "client_to_upstream": to_upstream,
                            "upstream_to_client": to_client,
                        },
                    }
                )
        connect = {
            outcome: {"count": count, "latency_seconds_total": self._attempt_latency[outcome]}
            for outcome, count in self._attempt_counts.items()
        }
        return {
            "bytes": {"client_to_upstream": sent, "upstream_to_client": received},
            "sessions": {
                "active": len(live),
                "completed": completed,
                "completed_lifetime_seconds_total": lifetime,
                "live": live,
            },
            "connect": {**connect, "setup_failed_after_connect": setup_errors},
            "rejected": self._rejected.copy(),
        }

    def _record_attempt(self, outcome: str, latency: float) -> None:
        self._attempt_counts[outcome] += 1
        self._attempt_latency[outcome] += latency

    def _log_stats(self) -> None:
        if self._state is _ServerState.SERVING and self._stats_interval is not None:
            if logger.isEnabledFor(logging.INFO):
                logger.info("Proxy statistics: %s", json.dumps(self.get_stats(), allow_nan=False))
            loop = asyncio.get_running_loop()
            self._stats_timer = loop.call_later(self._stats_interval, self._log_stats)

    def close_session(self, session_id: str) -> bool:
        """Request closure of a known session and return whether it was found."""
        self._check_loop()
        session = self._sessions.get(session_id)
        if session is None:
            return False
        session.close()
        return True

    def _make_client(self) -> _RelayProtocol:
        protocol = _RelayProtocol(
            server_side=True, on_transport=self._reserve, on_event=self._client_event
        )
        self._pending[protocol] = None
        return protocol

    def _reserve(self, protocol: _RelayProtocol) -> bool:
        self._pending[protocol] = protocol.transport
        if (
            self._state is _ServerState.SERVING
            and len(self._reservations) + len(self._sessions) < self._max_sessions
        ):
            self._reservations.add(protocol)
            return True
        reason = "limit" if self._state is _ServerState.SERVING else "not_serving"
        self._rejected[reason] += 1
        self._close_pending(protocol.transport)
        return False

    def _client_event(self, protocol: _RelayProtocol, event: _RelayEvent) -> None:
        if event is _RelayEvent.READY:
            self._admit(protocol)
        elif event is _RelayEvent.INIT_FAILED:
            self._close_pending(protocol.transport)
        elif event is _RelayEvent.LOST:
            asyncio.get_running_loop().call_soon(self._discard_pending, protocol)

    def _admit(self, protocol: _RelayProtocol) -> None:
        if self._state is not _ServerState.SERVING or protocol not in self._reservations:
            if protocol in self._reservations:
                self._rejected["not_serving"] += 1
            self._close_pending(protocol.transport)
            return
        session_id = str(self._next_session_id)
        try:
            session = TelnetProxy._create(
                session_id=session_id,
                client=protocol,
                candidates=self._ordered_candidates(),
                connect_timeout=self._connect_timeout,
                close_timeout=self._close_timeout,
                half_close_timeout=self._half_close_timeout,
                on_attempt=self._record_attempt,
            )
        except Exception as exc:
            logger.warning("Cannot initialize proxy session (%s)", type(exc).__name__)
            self._close_pending(protocol.transport)
            return

        self._reservations.remove(protocol)
        del self._pending[protocol]
        self._sessions[session_id] = session
        self._next_session_id += 1
        if self._load_balance == "round_robin":
            self._next_upstream = (self._next_upstream + 1) % len(self._upstreams)
        session._add_closed_callback(self._session_closed)
        try:
            session._start()
        except Exception as exc:
            logger.warning("Cannot start proxy session (%s)", type(exc).__name__)
            session.close()

    def _ordered_candidates(self) -> Tuple[Upstream, ...]:
        if self._load_balance == "random":
            primary = tuple(random.sample(self._upstreams, len(self._upstreams)))
        else:
            index = self._next_upstream
            primary = self._upstreams[index:] + self._upstreams[:index]
        return primary + self._backups

    def _discard_pending(self, protocol: _RelayProtocol) -> None:
        self._pending.pop(protocol, None)
        self._reservations.discard(protocol)
        self._resource_finished()

    def _session_closed(self, session: TelnetProxy) -> None:
        closed = session._closed_at
        if closed is None:
            raise RuntimeError("Proxy session closure was not confirmed")
        self._completed += 1
        self._completed_lifetime += closed - session._admitted_at
        self._completed_bytes[0] += session._bytes_forwarded[0]
        self._completed_bytes[1] += session._bytes_forwarded[1]
        self._completed_setup_errors += session._setup_failed
        del self._sessions[session.session_id]
        self._resource_finished()

    def close(self) -> None:
        """Stop admitting clients and request closure of all sessions."""
        loop = self._bind()
        if self._state in (_ServerState.CLOSING, _ServerState.CLOSED):
            return
        if self._state is _ServerState.NEW:
            self._finish_close()
            return

        self._state = _ServerState.CLOSING
        if self._stats_timer is not None:
            self._stats_timer.cancel()
            self._stats_timer = None
        deadline = loop.time() + self._close_timeout
        if not self._started.done():
            self._started.set_result(False)
        if self._start_task is not None and not self._start_task.done():
            self._start_task.cancel()
        self._stop_accepting()
        for session in tuple(self._sessions.values()):
            session.close()
        for transport in tuple(self._pending.values()):
            self._close_pending(transport)
        self._cleanup_task = loop.create_task(self._cleanup(deadline))

    async def wait_closed(self) -> None:
        """Wait for confirmed shutdown, or raise TimeoutError when its budget expires."""
        self._check_loop()
        if self._state is _ServerState.NEW:
            raise RuntimeError("Proxy server has not started or been closed")
        if not self._closed.done() and not await asyncio.shield(self._close_within_budget):
            raise asyncio.TimeoutError("Proxy server shutdown was not confirmed")

    def _stop_accepting(self) -> None:
        for listener, task in self._accept_tasks.items():
            # A worker transferring a socket is not cancelled.
            _stop_tcp_accept(listener, task, self._accepting)

    def _close_pending(self, transport: Optional[asyncio.Transport]) -> None:
        if transport is None:
            return
        try:
            if self._aborting:
                transport.abort()
            elif not transport.is_closing():
                transport.close()
        except Exception as exc:
            logger.warning("Cannot close pending proxy transport (%s)", type(exc).__name__)

    async def _cleanup(self, deadline: float) -> None:
        if await self._wait_for_resources(deadline):
            return
        self._aborting = True
        for transport in tuple(self._pending.values()):
            self._close_pending(transport)
        if await self._wait_for_resources(deadline + _ABORT_GRACE):
            return
        logger.warning(
            "Proxy shutdown timed out: %d sessions, %d pending accepts, %d listener tasks",
            len(self._sessions),
            len(self._pending),
            len(self._accept_tasks),
        )
        self._close_within_budget.set_result(False)

    async def _wait_for_resources(self, deadline: float) -> bool:
        while not self._try_finish_close():
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(self._changed.wait(), remaining)
            except asyncio.TimeoutError:
                pass
            self._changed.clear()
        return True

    def _resource_finished(self) -> None:
        if self._close_within_budget.done():
            self._try_finish_close()
        else:
            self._changed.set()

    def _try_finish_close(self) -> bool:
        if self._state is _ServerState.CLOSED:
            return True
        startup_finished = self._start_task is None or self._start_task.done()
        if startup_finished and not (self._accept_tasks or self._pending or self._sessions):
            self._finish_close()
            return True
        return False

    def _finish_close(self) -> None:
        self._state = _ServerState.CLOSED
        self._closed.set_result(None)
        if not self._close_within_budget.done():
            self._close_within_budget.set_result(True)
