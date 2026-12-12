"""Byte-transparent Telnet relay sessions and their transport protocol."""

# std imports
import errno
import socket
import asyncio
import inspect
import logging
import builtins
from enum import Enum, auto
from typing import Any, Tuple, Union, Callable, Optional, Coroutine, cast

# local
from .stream_reader import TelnetReader
from .stream_writer import TelnetWriter

__all__ = ("TelnetProxy",)

Upstream = Tuple[str, int]
TCPAddress = Union[Tuple[str, int], Tuple[str, int, int, int]]

_RELAY_CHUNK = 16 * 1024
_ABORT_GRACE = 1.0
_CONNECT_BUDGET = 30.0

_DNS_FAILURES = {
    socket.EAI_AGAIN,
    socket.EAI_NONAME,
    getattr(socket, "EAI_NODATA", socket.EAI_NONAME),
}
_TCP_FAILURES = {
    errno.ECONNABORTED,
    errno.ECONNREFUSED,
    errno.ECONNRESET,
    errno.EHOSTUNREACH,
    errno.ENETDOWN,
    errno.ENETUNREACH,
    errno.ETIMEDOUT,
}
# Proactor can report Win32 status codes rather than Winsock or POSIX errno.
_WINDOWS_FAILURES = {1225, 1231, 1232, 1236, 10050, 10051, 10053, 10054, 10060, 10061, 10065}
_EXCEPTION_GROUP = getattr(builtins, "BaseExceptionGroup", ())


def _can_fail_over(error: BaseException) -> bool:
    if isinstance(error, _EXCEPTION_GROUP):
        return bool(error.exceptions) and all(_can_fail_over(exc) for exc in error.exceptions)
    if isinstance(error, (asyncio.TimeoutError, TimeoutError)):
        return True
    if isinstance(error, socket.gaierror):
        return error.errno in _DNS_FAILURES
    if isinstance(error, OSError):
        winerror = getattr(error, "winerror", None)
        if winerror is not None:
            return winerror in _WINDOWS_FAILURES
        return error.errno in _TCP_FAILURES or error.errno in _WINDOWS_FAILURES
    return False


class _RelayEvent(Enum):
    READY = auto()
    INIT_FAILED = auto()
    EOF = auto()
    LOST = auto()


class _RelayProtocol(asyncio.Protocol):
    """
    Adapt one TCP transport to the byte-oriented Telnet streams.

    Owner callbacks must be synchronous, non-blocking, and must not raise.
    ``on_transport`` runs after storing the transport, before constructing
    streams. The owner must record the transport before any fallible work and
    remains responsible for closing it even if the callback returns False to
    decline stream setup.

    ``ready`` is a shared future owned by this protocol. Await it through
    ``asyncio.shield(protocol.ready)`` and do not cancel it directly. It resolves
    to True on successful setup and False otherwise; ``init_error`` records
    failures. ``on_event`` reports subsequent events. On LOST, the owner can
    defer finalization with ``loop.call_soon`` until the callback has returned.
    """

    def __init__(
        self,
        *,
        server_side: bool,
        on_transport: Callable[["_RelayProtocol"], bool],
        on_event: Callable[["_RelayProtocol", _RelayEvent], None],
    ) -> None:
        self._server_side = server_side
        self._on_transport = on_transport
        self._on_event = on_event
        self.transport: Optional[asyncio.Transport] = None
        self.reader: Optional[TelnetReader] = None
        self.writer: Optional[TelnetWriter] = None
        self.ready: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        self.init_error: Optional[Exception] = None
        self.received_eof = False
        self.first_fin_at: Optional[float] = None
        self.lost = False
        self.loss: Optional[Exception] = None
        self._write_paused = False
        self._drain_waiter: Optional[asyncio.Future[None]] = None
        self._owner_transferred = False

    def _transfer_owner(
        self,
        on_transport: Callable[["_RelayProtocol"], bool],
        on_event: Callable[["_RelayProtocol", _RelayEvent], None],
    ) -> None:
        """Replace the provisional owner of an already accepted protocol."""
        if self._owner_transferred:
            raise RuntimeError("Client transport already belongs to a session")
        self._on_transport = on_transport
        self._on_event = on_event
        self._owner_transferred = True

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        tcp_transport = cast(asyncio.Transport, transport)
        self.transport = tcp_transport
        if not self._on_transport(self) or self.lost or tcp_transport.is_closing():
            self._resolve_ready(False)
            return

        try:
            reader = self.reader = TelnetReader()
            reader.set_transport(tcp_transport)
            writer = TelnetWriter(
                tcp_transport,
                self,
                server=self._server_side,
                client=not self._server_side,
                reader=reader,
            )
            # A standalone logger does not inherit the library's TRACE setting.
            writer.log = logging.Logger(f"{__name__}.writer", level=logging.DEBUG)
            writer.log.propagate = False
        except Exception as exc:
            self.init_error = exc
            self._resolve_ready(False)
            self._on_event(self, _RelayEvent.INIT_FAILED)
            return

        if self.lost or tcp_transport.is_closing():
            self._resolve_ready(False)
            return
        self.writer = writer
        self._resolve_ready(True)
        self._on_event(self, _RelayEvent.READY)

    def _resolve_ready(self, result: bool) -> None:
        if not self.ready.done():
            self.ready.set_result(result)

    def data_received(self, data: bytes) -> None:
        reader = self.reader
        if (
            reader is not None
            and self.writer is not None
            and not self.lost
            and not self.received_eof
        ):
            reader.feed_data(data)

    def eof_received(self) -> bool:
        reader = self.reader
        if (
            reader is not None
            and self.writer is not None
            and not self.lost
            and not self.received_eof
        ):
            self.received_eof = True
            self.first_fin_at = self.ready.get_loop().time()
            reader.feed_eof()
            self._on_event(self, _RelayEvent.EOF)
        return True

    def connection_lost(self, exc: Optional[Exception]) -> None:
        if self.lost:
            return
        self.lost = True
        self.loss = exc
        self._resolve_ready(False)
        self._wake_drain_waiter()
        try:
            if self.reader is not None:
                if exc is None:
                    self.reader.feed_eof()
                else:
                    self.reader.set_exception(exc)
        finally:
            self._on_event(self, _RelayEvent.LOST)

    def pause_writing(self) -> None:
        self._write_paused = True

    def resume_writing(self) -> None:
        self._write_paused = False
        self._wake_drain_waiter()

    def _wake_drain_waiter(self) -> None:
        waiter = self._drain_waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _check_write_open(self) -> None:
        """Check before send_iac, which silently drops writes on closing transports."""
        if self.loss is not None:
            raise self.loss
        if self.lost or (self.transport is not None and self.transport.is_closing()):
            raise ConnectionResetError("Relay transport closed")
        if self.writer is None:
            raise RuntimeError("Relay streams are not ready")

    async def _drain_helper(self) -> None:
        self._check_write_open()
        if self._drain_waiter is not None:
            raise RuntimeError("Another coroutine is already waiting for relay drain")
        while self._write_paused:
            waiter = asyncio.get_running_loop().create_future()
            self._drain_waiter = waiter
            try:
                await waiter
            finally:
                self._drain_waiter = None
            self._check_write_open()


class _SessionState(Enum):
    CONNECTING = auto()
    RELAYING = auto()
    CLOSING = auto()
    CLOSED = auto()


def _peer_address(transport: asyncio.Transport) -> TCPAddress:
    address = transport.get_extra_info("peername")
    if not isinstance(address, tuple) or len(address) not in (2, 4):
        raise ValueError("Relay transport has no valid TCP peer address")
    if not isinstance(address[0], str) or not address[0]:
        raise ValueError("Relay transport has no valid TCP peer address")
    # Socket address fields must be plain integers, excluding bool and other subclasses.
    # pylint: disable-next=unidiomatic-typecheck
    if any(type(value) is not int for value in address[1:]):
        raise ValueError("Relay transport has no valid TCP peer address")
    if not 1 <= address[1] <= 65535 or any(value < 0 for value in address[2:]):
        raise ValueError("Relay transport has no valid TCP peer address")
    return cast(TCPAddress, address)


class TelnetProxy:
    """A single Telnet relay session created and started by the library."""

    def __init__(
        self,
        *,
        session_id: str,
        client: _RelayProtocol,
        client_address: TCPAddress,
        client_transport: asyncio.Transport,
        candidates: Tuple[Upstream, ...],
        connect_timeout: float,
        half_close_timeout: float,
        close_timeout: float,
        on_attempt: Optional[Callable[[str, float], None]] = None,
    ) -> None:
        """Initialize session state without starting network I/O."""
        self._loop = asyncio.get_running_loop()
        self._session_id = session_id
        self._client = client
        self._client_address = client_address
        self._candidates = candidates
        self._upstream_address: Optional[TCPAddress] = None
        self._connect_timeout = connect_timeout
        self._half_close_timeout = half_close_timeout
        self._close_timeout = close_timeout
        self._on_attempt = on_attempt
        self._attempt_started_at: Optional[float] = None
        self._admitted_at = self._loop.time()
        self._closed_at: Optional[float] = None
        self._setup_failed = False
        self._tcp_connected = False
        self._state = _SessionState.CONNECTING
        self._closing_at: Optional[float] = None
        self._close_error: Optional[Exception] = None
        self._closed: asyncio.Future[None] = self._loop.create_future()
        self._close_within_budget: asyncio.Future[bool] = self._loop.create_future()
        self._resources_changed = asyncio.Event()
        self._transports = {client_transport: False}
        self._aborting = False
        self._upstream_protocol = self._new_upstream_protocol()
        self._run_task: Optional[asyncio.Task[None]] = None
        self._connect_task: Optional[asyncio.Task[None]] = None
        self._cleanup_task: Optional[asyncio.Task[None]] = None
        self._relay_tasks: Tuple[asyncio.Task[None], ...] = ()
        # Client to upstream, then upstream to client.
        self._bytes_forwarded = [0, 0]
        self._factory_called = False
        self._connect_cancel_requested = False
        self._attempt_expired: Optional[asyncio.Future[None]] = None
        self._can_try_next = False
        self._connect_deadline: Optional[float] = None
        self._connect_budget_deadline: Optional[float] = None
        self._half_close_deadline: Optional[float] = None
        self._deadline_timer: Optional[asyncio.TimerHandle] = None

    @classmethod
    def _create(
        cls,
        *,
        session_id: str,
        client: _RelayProtocol,
        candidates: Tuple[Upstream, ...],
        connect_timeout: float = 10.0,
        half_close_timeout: float = 30.0,
        close_timeout: float = 5.0,
        on_attempt: Optional[Callable[[str, float], None]] = None,
    ) -> "TelnetProxy":
        """Take ownership from the accepting code, which owns failures before transfer."""
        loop = asyncio.get_running_loop()
        if client.ready.get_loop() is not loop:
            raise RuntimeError("Client transport belongs to a different event loop")
        transport = client.transport
        if transport is None or client.lost or transport.is_closing():
            raise RuntimeError("Client relay streams are not ready")
        if not client.ready.done() or client.ready.cancelled() or not client.ready.result():
            raise RuntimeError("Client relay streams are not ready")
        if (
            client.init_error is not None
            or client.reader is None
            or client.writer is None
            or not client.writer.server
        ):
            raise RuntimeError("Client relay streams are not ready")
        session = cls(
            session_id=session_id,
            client=client,
            client_address=_peer_address(transport),
            client_transport=transport,
            candidates=candidates,
            connect_timeout=connect_timeout,
            half_close_timeout=half_close_timeout,
            close_timeout=close_timeout,
            on_attempt=on_attempt,
        )
        client._transfer_owner(session._register_upstream, session._on_event)
        session._observe_fin(client)
        return session

    @property
    def session_id(self) -> str:
        """Return the stable identifier of this session."""
        return self._session_id

    @property
    def client_address(self) -> TCPAddress:
        """Return the actual client TCP peer address."""
        return self._client_address

    @property
    def upstream_address(self) -> Optional[TCPAddress]:
        """Return the actual upstream peer address, if a connection was accepted."""
        return self._upstream_address

    def is_closing(self) -> bool:
        """Return whether session shutdown has started."""
        return self._state in (_SessionState.CLOSING, _SessionState.CLOSED)

    def close(self) -> None:
        """Request shutdown without waiting for the transports to close."""
        self._check_loop()
        self._begin_close()

    async def wait_closed(self) -> None:
        """Wait for confirmed shutdown, or raise TimeoutError if its budget expires."""
        self._check_loop()
        if not self._closed.done() and not await asyncio.shield(self._close_within_budget):
            raise asyncio.TimeoutError("Relay shutdown was not confirmed")

    def _add_closed_callback(self, callback: Callable[["TelnetProxy"], None]) -> None:
        """Notify the session owner only when all resources are confirmed closed."""
        self._closed.add_done_callback(lambda future: callback(self))

    def _check_loop(self) -> None:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Relay session belongs to a different event loop")

    def _start(self) -> None:
        self._check_loop()
        if self._run_task is not None or self.is_closing():
            raise RuntimeError("Relay session cannot be started again")
        self._run_task = self._start_task(self._run)
        self._run_task.add_done_callback(self._work_done)

    def _start_task(
        self, work: Callable[[], Coroutine[Any, Any, None]], *, during_close: bool = False
    ) -> asyncio.Task[None]:
        gate = self._loop.create_future()

        async def run() -> None:
            await gate
            if during_close or not self.is_closing():
                await work()

        def release() -> None:
            if not gate.done():
                gate.set_result(None)

        # An eager task factory may enter run() before create_task() returns.
        task = self._loop.create_task(run())
        self._loop.call_soon(release)
        return task

    async def _run(self) -> None:
        if not self._check_deadlines():
            return
        await self._dial()
        if not self._check_deadlines():
            return
        self._client._check_write_open()
        self._upstream_protocol._check_write_open()
        self._state = _SessionState.RELAYING
        await self._run_relay()

    async def _run_relay(self) -> None:
        client, upstream = self._client, self._upstream_protocol
        self._relay_tasks = (
            self._start_task(lambda: self._pump(client, upstream, 0)),
            self._start_task(lambda: self._pump(upstream, client, 1)),
        )
        for task in self._relay_tasks:
            task.add_done_callback(self._work_done)
        await asyncio.wait(self._relay_tasks)

    async def _pump(
        self, source: _RelayProtocol, destination: _RelayProtocol, direction: int
    ) -> None:
        reader, writer = source.reader, destination.writer
        if reader is None or writer is None:
            raise RuntimeError("Relay streams are not ready")
        while self._check_deadlines():
            data = await reader.read(_RELAY_CHUNK)
            if not self._check_deadlines():
                return
            destination._check_write_open()
            if not data:
                # Previous chunks have passed drain; TCP queues FIN after buffered writes.
                if not writer.can_write_eof():
                    raise NotImplementedError("Relay transport does not support half-close")
                writer.write_eof()
                return
            writer.send_iac(data)
            if self.is_closing():
                return
            destination._check_write_open()
            self._bytes_forwarded[direction] += len(data)
            await writer.drain()

    async def _dial(self) -> None:
        # Older loops may flatten different address errors into an OSError with no errno.
        try:
            all_errors = inspect.signature(self._loop.create_connection).parameters.get(
                "all_errors"
            )
            supports_all_errors = all_errors is not None and all_errors.kind in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        except (TypeError, ValueError):
            supports_all_errors = False

        self._connect_budget_deadline = self._loop.time() + _CONNECT_BUDGET
        for index, address in enumerate(self._candidates):
            self._can_try_next = index + 1 < len(self._candidates)
            if index:
                self._upstream_protocol = self._new_upstream_protocol()
            error = await self._attempt(address, supports_all_errors)
            if self.is_closing() or error is None:
                return
            if not self._can_try_next or not _can_fail_over(error):
                raise error
            await self._finish_failed_attempt()
            if self.is_closing():
                return

    def _new_upstream_protocol(self) -> _RelayProtocol:
        return _RelayProtocol(
            server_side=False, on_transport=self._register_upstream, on_event=self._on_event
        )

    async def _attempt(self, address: Upstream, all_errors: bool) -> Optional[BaseException]:
        if not self._check_deadlines():
            return None
        self._factory_called = False
        self._connect_cancel_requested = False
        expired = self._attempt_expired = self._loop.create_future()
        self._connect_deadline = self._loop.time() + self._connect_timeout
        self._schedule_deadline()
        task = self._connect_task = self._start_task(
            lambda: self._open_upstream(address, all_errors)
        )
        task.add_done_callback(self._work_done)
        await asyncio.wait((task, expired), return_when=asyncio.FIRST_COMPLETED)
        # Resolve the timer/task race using the monotonic deadline, not callback order.
        if not self._check_deadlines():
            return None
        if expired.done():
            self._cancel_dial()
            await asyncio.wait((task,))
            if not task.cancelled():
                error = task.exception()
                if error is not None and (self._factory_called or not _can_fail_over(error)):
                    raise error
            return asyncio.TimeoutError("Upstream connection timed out")
        self._connect_deadline = None
        self._schedule_deadline()
        if task.cancelled():
            raise asyncio.CancelledError
        error = task.exception()
        if error is not None:
            if self._factory_called:
                raise error
            return error

        upstream = self._upstream_protocol
        if self.is_closing():
            return None
        ready = await asyncio.shield(upstream.ready)
        if upstream.init_error is not None:
            raise upstream.init_error
        if not ready or upstream.reader is None or upstream.writer is None:
            raise RuntimeError("Upstream relay streams are not ready")
        return None

    async def _finish_failed_attempt(self) -> None:
        transport = self._upstream_protocol.transport
        if transport is not None:
            self._close_transport(transport)
            while not self._transports[transport]:
                await self._resources_changed.wait()
                self._resources_changed.clear()
            del self._transports[transport]

    def _protocol_factory(self) -> _RelayProtocol:
        self._factory_called = True
        self._check_deadlines()
        if not self.is_closing() and not self._attempt_timed_out():
            self._tcp_connected = True
            self._record_attempt("succeeded")
            self._connect_deadline = None
            self._connect_budget_deadline = None
            self._schedule_deadline()
        return self._upstream_protocol

    async def _open_upstream(self, address: Upstream, all_errors: bool) -> None:
        if not self._check_deadlines() or self._attempt_timed_out():
            return
        options = {"all_errors": True} if all_errors else {}
        self._attempt_started_at = self._loop.time()
        try:
            transport, side = await self._loop.create_connection(
                self._protocol_factory, *address, **options
            )
        except asyncio.CancelledError:
            self._record_attempt("cancelled")
            raise
        except BaseException:
            self._record_attempt("failed")
            raise
        # Track the returned resource even if a loop violates the expected handoff.
        registered = transport in self._transports
        self._transports.setdefault(transport, False)
        if not registered and (self.is_closing() or self._attempt_timed_out()):
            self._close_transport(transport)
        if not registered or side is not self._upstream_protocol or transport is not side.transport:
            self._record_attempt("failed")
            raise RuntimeError("Dial returned a different transport or protocol")

    def _register_upstream(self, side: _RelayProtocol) -> bool:
        transport = side.transport
        if transport is None:
            self._begin_close(RuntimeError("Upstream protocol did not register a transport"))
            return False
        self._transports.setdefault(transport, False)
        if not self._check_deadlines() or self._attempt_timed_out():
            self._close_transport(transport)
            return False
        try:
            self._upstream_address = _peer_address(transport)
        except Exception as exc:
            self._begin_close(exc)
            return False
        return True

    def _on_event(self, side: _RelayProtocol, event: _RelayEvent) -> None:
        if event is _RelayEvent.EOF:
            self._observe_fin(side)
        elif event is _RelayEvent.INIT_FAILED:
            self._begin_close(side.init_error)
        elif event is _RelayEvent.LOST:
            if side is self._client or not self._attempt_timed_out():
                self._begin_close(side.loss, client_lost=side is self._client)
            # The transport may release the socket after returning from connection_lost().
            self._loop.call_soon(self._confirm_transport_closed, side.transport)
        # READY is consumed through the shielded readiness future.

    def _observe_fin(self, side: _RelayProtocol) -> None:
        if side.first_fin_at is None or self._half_close_deadline is not None or self.is_closing():
            return
        self._half_close_deadline = side.first_fin_at + self._half_close_timeout
        self._schedule_deadline()

    def _schedule_deadline(self) -> None:
        if self._deadline_timer is not None:
            self._deadline_timer.cancel()
        deadlines = (
            self._connect_deadline,
            self._connect_budget_deadline,
            self._half_close_deadline,
        )
        deadline = min((value for value in deadlines if value is not None), default=None)
        self._deadline_timer = (
            self._loop.call_at(deadline, self._on_deadline) if deadline is not None else None
        )

    def _on_deadline(self) -> None:
        if self._check_deadlines():
            # call_at may fire up to one clock-resolution interval early.
            self._schedule_deadline()

    def _check_deadlines(self) -> bool:
        if self.is_closing():
            return False
        now = self._loop.time()
        if self._half_close_deadline is not None and now >= self._half_close_deadline:
            self._begin_close(
                asyncio.TimeoutError("Relay half-close deadline expired"), timed_out=True
            )
        elif self._connect_budget_deadline is not None and now >= self._connect_budget_deadline:
            self._begin_close(
                asyncio.TimeoutError("Upstream connection budget expired"), timed_out=True
            )
        elif self._connect_deadline is not None and now >= self._connect_deadline:
            if self._can_try_next and self._attempt_expired is not None:
                self._record_attempt("failed")
                self._connect_deadline = None
                self._attempt_expired.set_result(None)
            else:
                self._begin_close(
                    asyncio.TimeoutError("Upstream connection timed out"), timed_out=True
                )
        return not self.is_closing()

    def _attempt_timed_out(self) -> bool:
        return self._attempt_expired is not None and self._attempt_expired.done()

    def _record_attempt(self, outcome: str) -> None:
        started = self._attempt_started_at
        if started is None:
            return
        self._attempt_started_at = None
        if self._on_attempt is not None:
            self._on_attempt(outcome, self._loop.time() - started)

    def _cancel_dial(self) -> None:
        task = self._connect_task
        if (
            task is not None
            and not task.done()
            and not self._factory_called
            and not self._connect_cancel_requested
        ):
            self._connect_cancel_requested = True
            task.cancel()

    def _begin_close(
        self,
        error: Optional[Exception] = None,
        *,
        timed_out: bool = False,
        client_lost: bool = False,
    ) -> None:
        if self.is_closing():
            return
        self._record_attempt("failed" if timed_out else "cancelled")
        self._setup_failed = (
            self._tcp_connected
            and self._state is _SessionState.CONNECTING
            and error is not None
            and not timed_out
            and not client_lost
        )
        self._closing_at = self._loop.time()
        self._close_error = error
        self._state = _SessionState.CLOSING
        if self._deadline_timer is not None:
            self._deadline_timer.cancel()
        self._cleanup_task = self._start_task(self._cleanup, during_close=True)
        self._cleanup_task.add_done_callback(self._cleanup_done)

    async def _cleanup(self) -> None:
        closing_at = self._closing_at
        if closing_at is None:
            raise RuntimeError("Relay shutdown has not started")
        deadline = closing_at + self._close_timeout
        for task in (self._run_task, *self._relay_tasks):
            if task is not None and not task.done():
                task.cancel()
        self._cancel_dial()
        # Once the factory has run, let create_connection settle its transport
        # handoff. The cancelled coordinator cannot publish RELAYING.
        for transport in tuple(self._transports):
            self._close_transport(transport)
        if await self._wait_for_close(deadline):
            return
        self._aborting = True
        for transport in tuple(self._transports):
            self._close_transport(transport)
        if await self._wait_for_close(deadline + _ABORT_GRACE):
            return

        labels = {self._client.transport: "client", self._upstream_protocol.transport: "upstream"}
        pending_transports = [
            labels.get(transport, "unmatched dial transport")
            for transport, confirmed in self._transports.items()
            if not confirmed
        ]
        pending_tasks = sum(not task.done() for task in self._work_tasks())
        logging.getLogger(__name__).warning(
            "Relay shutdown timed out: unconfirmed transports: %s; %d pending task(s)",
            ", ".join(pending_transports) or "none",
            pending_tasks,
        )
        self._close_within_budget.set_result(False)

    async def _wait_for_close(self, deadline: float) -> bool:
        while not self._try_finish_close():
            remaining = deadline - self._loop.time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(self._resources_changed.wait(), remaining)
            except asyncio.TimeoutError:
                pass
            self._resources_changed.clear()
        return True

    def _close_transport(self, transport: asyncio.Transport) -> None:
        if self._transports[transport]:
            return
        try:
            if self._aborting:
                transport.abort()
            elif not transport.is_closing():
                transport.close()
        except Exception as exc:
            logging.getLogger(__name__).error(
                "Relay transport shutdown failed (%s)", type(exc).__name__
            )

    def _confirm_transport_closed(self, transport: Optional[asyncio.Transport]) -> None:
        if transport is not None and transport in self._transports:
            self._transports[transport] = True
            self._resource_finished()

    def _work_done(self, task: asyncio.Task[None]) -> None:
        error = None if task.cancelled() else task.exception()
        if task is not self._connect_task and (
            task is self._run_task or task.cancelled() or error is not None
        ):
            self._begin_close(error)
        self._resource_finished()

    def _resource_finished(self) -> None:
        if self._close_within_budget.done():
            # Late callbacks can still confirm closure after the cleanup budget.
            if not self._closed.done():
                self._try_finish_close()
        else:
            self._resources_changed.set()

    def _cleanup_done(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled():
            error = task.exception()
            if error is not None:
                logging.getLogger(__name__).error("Relay cleanup failed (%s)", type(error).__name__)

    def _try_finish_close(self) -> bool:
        if any(not task.done() for task in self._work_tasks()):
            return False
        if not all(self._transports.values()):
            return False
        self._state = _SessionState.CLOSED
        self._closed_at = self._loop.time()
        self._closed.set_result(None)
        if not self._close_within_budget.done():
            self._close_within_budget.set_result(True)
        return True

    def _work_tasks(self) -> Tuple[asyncio.Task[None], ...]:
        return tuple(
            task
            for task in (self._run_task, self._connect_task, *self._relay_tasks)
            if task is not None
        )
