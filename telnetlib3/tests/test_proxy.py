"""Tests for the internal byte-transparent relay protocol."""

# std imports
import os
import sys
import json
import zlib
import errno
import socket
import struct
import asyncio
import logging
import builtins
from contextlib import asynccontextmanager

# 3rd party
import pytest

# local
from telnetlib3 import proxy, stream_writer
from telnetlib3.proxy import _RelayEvent, _RelayProtocol
from telnetlib3.accessories import TRACE
from telnetlib3.proxy_server import ProxyServer
from telnetlib3.stream_reader import TelnetReader
from telnetlib3.stream_writer import TelnetWriter
from telnetlib3.tests.accessories import MockTransport


class ReadingTransport(MockTransport):
    """Record reader pause and resume calls."""

    def __init__(self):
        super().__init__()
        self.reading_events = []

    def pause_reading(self):
        self.reading_events.append("pause")

    def resume_reading(self):
        self.reading_events.append("resume")


@pytest.fixture
def relay():
    def make(*, server_side=True, on_transport=lambda side: True):
        events = []
        side = _RelayProtocol(
            server_side=server_side,
            on_transport=on_transport,
            on_event=lambda side, event: events.append(event),
        )
        transport = ReadingTransport()
        side.connection_made(transport)
        return side, transport, events

    return make


async def next_turn():
    loop = asyncio.get_running_loop()
    turn = loop.create_future()
    loop.call_soon(turn.set_result, None)
    await turn


@asynccontextmanager
async def blocked_drain(side):
    side.pause_writing()
    task = asyncio.create_task(side.writer.drain())
    try:
        await next_turn()
        assert side._drain_waiter is not None
        assert not side._drain_waiter.done()
        yield task
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("server_side", [True, False], ids=["server", "client"])
async def test_registers_transport_before_constructing_byte_streams(relay, server_side):
    transports = []

    def register(side):
        transports.append(side.transport)
        assert side.transport is not None
        assert side.reader is None and side.writer is None
        assert not side.ready.done()
        return True

    side, transport, events = relay(server_side=server_side, on_transport=register)
    assert transports == [transport]
    assert await side.ready is True
    assert side.init_error is None
    assert events == [_RelayEvent.READY]
    assert type(side.reader) is TelnetReader
    assert type(side.writer) is TelnetWriter
    assert side.writer.server is server_side
    assert side.writer.client is not server_side


async def test_cancelling_shielded_ready_waiter_preserves_readiness():
    events = []
    side = _RelayProtocol(
        server_side=True,
        on_transport=lambda side: True,
        on_event=lambda side, event: events.append(event),
    )

    async def wait_ready():
        return await asyncio.shield(side.ready)

    waiter = asyncio.create_task(wait_ready())
    await next_turn()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert not side.ready.done()

    side.connection_made(ReadingTransport())
    assert await wait_ready() is True
    assert events == [_RelayEvent.READY]


async def test_owner_can_decline_setup_after_registration(relay, monkeypatch):
    def unexpected_stream(*args, **kwargs):
        pytest.fail("Declined transport must not create streams")

    def decline(side):
        assert side.transport is not None
        assert not side.ready.done()
        return False

    monkeypatch.setattr(proxy, "TelnetReader", unexpected_stream)
    side, transport, events = relay(on_transport=decline)
    assert side.transport is transport
    assert await side.ready is False
    assert side.reader is None and side.writer is None
    assert side.init_error is None
    assert events == []

    transport.close()
    assert not side.lost and events == []
    side.connection_lost(None)
    assert side.lost and side.loss is None
    assert events == [_RelayEvent.LOST]


async def test_transport_closed_during_registration_is_not_ready(relay):
    def close_on_registration(side):
        side.transport.close()
        return True

    side, _, events = relay(on_transport=close_on_registration)
    assert await side.ready is False
    assert side.reader is None and side.writer is None
    assert side.init_error is None and not side.lost and events == []


@pytest.mark.parametrize("failure_point", ["reader", "set_transport", "writer"])
@pytest.mark.parametrize("network_error", [False, True], ids=["clean-loss", "network-error"])
async def test_connection_lost_after_partial_initialization(
    relay, monkeypatch, failure_point, network_error
):
    failure = RuntimeError(failure_point)

    def fail(*args, **kwargs):
        raise failure

    if failure_point == "reader":
        monkeypatch.setattr(proxy, "TelnetReader", fail)
    elif failure_point == "set_transport":
        monkeypatch.setattr(TelnetReader, "set_transport", fail)
    else:
        monkeypatch.setattr(proxy, "TelnetWriter", fail)

    side, transport, events = relay()
    assert side.transport is transport
    assert await side.ready is False
    assert side.init_error is failure
    assert side.writer is None
    assert (side.reader is None) is (failure_point == "reader")
    assert events == [_RelayEvent.INIT_FAILED]
    assert not side.lost

    side.data_received(b"not published")
    loss = ConnectionResetError("network error") if network_error else None
    side.connection_lost(loss)
    assert side.lost and side.loss is loss
    assert events == [_RelayEvent.INIT_FAILED, _RelayEvent.LOST]
    if side.reader is not None:
        if loss is None:
            assert side.reader.at_eof()
        else:
            assert side.reader.exception() is loss


@pytest.mark.parametrize(
    "fragments",
    [
        (b"hello\r\n\xff\xfb\x00",),
        (b"\xff", b"\xfa\x18", b"\xff", b"\xff", b"\xff\xf0", b"\xff"),
        (bytes(range(256)), b"\xff\x01\xff\xfc", b"\x00\xff"),
    ],
    ids=["ordinary-and-iac", "fragmented-iac", "arbitrary-bytes"],
)
async def test_byte_streams_preserve_wire_data(relay, fragments):
    source, _, _ = relay()
    destination, transport, _ = relay(server_side=False)
    for fragment in fragments:
        source.data_received(fragment)
        pending = len(fragment)
        while pending:
            data = await source.reader.read(min(pending, 17))
            assert data
            destination._check_write_open()
            destination.writer.send_iac(data)
            await destination.writer.drain()
            pending -= len(data)

    assert b"".join(transport.writes) == b"".join(fragments)


async def test_uses_reader_backpressure(relay):
    side, transport, _ = relay()
    limit = 64 * 1024  # TelnetReader's default
    side.data_received(b"x" * (2 * limit))
    assert transport.reading_events == []
    side.data_received(b"y")
    assert transport.reading_events == ["pause"]
    assert await side.reader.read(limit) == b"x" * limit
    assert transport.reading_events == ["pause"]
    assert await side.reader.read(1) == b"x"
    assert transport.reading_events == ["pause", "resume"]


async def test_fin_keeps_buffered_tail_and_write_half_open(relay):
    side, transport, events = relay()
    side.data_received(b"tail\xff")
    assert side.eof_received() is True
    assert events == [_RelayEvent.READY, _RelayEvent.EOF]
    assert side.received_eof and not side.lost
    assert await side.reader.read(16) == b"tail\xff"
    assert await side.reader.read(16) == b""
    side._check_write_open()
    side.writer.send_iac(b"reply")
    assert transport.writes == [b"reply"]
    side.connection_lost(None)
    assert side.lost and side.loss is None
    assert events == [_RelayEvent.READY, _RelayEvent.EOF, _RelayEvent.LOST]


async def test_clean_connection_loss_is_not_fin(relay):
    side, _, events = relay()
    side.connection_lost(None)
    assert side.lost and not side.received_eof
    assert await side.reader.read(16) == b""
    assert events == [_RelayEvent.READY, _RelayEvent.LOST]


@pytest.mark.parametrize("reader_method", ["feed_eof", "set_exception"])
async def test_connection_lost_notifies_owner_once_if_reader_raises(
    relay, monkeypatch, reader_method
):
    side, _, events = relay()
    failure = RuntimeError("reader notification failed")

    def fail(*args):
        raise failure

    monkeypatch.setattr(side.reader, reader_method, fail)
    loss = None if reader_method == "feed_eof" else ConnectionResetError("network error")
    with pytest.raises(RuntimeError) as caught:
        side.connection_lost(loss)
    assert caught.value is failure
    assert side.lost and side.loss is loss
    assert events == [_RelayEvent.READY, _RelayEvent.LOST]

    side.connection_lost(loss)
    assert events == [_RelayEvent.READY, _RelayEvent.LOST]


async def test_owner_can_finalize_after_connection_lost_returns():
    loop = asyncio.get_running_loop()
    callback_returned = loop.create_future()
    finalized = loop.create_future()

    def on_event(side, event):
        if event is _RelayEvent.LOST:
            assert side.lost and side.reader.at_eof()
            loop.call_soon(lambda: finalized.set_result(callback_returned.done()))

    side = _RelayProtocol(server_side=True, on_transport=lambda side: True, on_event=on_event)
    side.connection_made(ReadingTransport())
    side.connection_lost(None)
    assert not finalized.done()
    callback_returned.set_result(None)
    assert await finalized is True


async def test_drain_without_pause(relay):
    side, _, _ = relay()
    await side.writer.drain()
    assert side._drain_waiter is None


async def test_drain_resumes_after_pause(relay):
    side, _, _ = relay()
    async with blocked_drain(side) as task:
        side.resume_writing()
        await task
    assert side._drain_waiter is None


async def test_drain_waits_again_after_another_pause(relay):
    side, _, _ = relay()
    async with blocked_drain(side) as task:
        first_waiter = side._drain_waiter
        side.resume_writing()
        side.resume_writing()  # The first waiter is done but the task has not resumed.
        side.pause_writing()
        await next_turn()
        assert first_waiter.done()
        assert side._drain_waiter is not None and side._drain_waiter is not first_waiter
        assert not side._drain_waiter.done() and not task.done()
        side.resume_writing()
        await task
    assert side._drain_waiter is None


async def test_cancelled_drain_releases_waiter_for_reuse(relay):
    side, _, _ = relay()
    async with blocked_drain(side) as task:
        waiter = side._drain_waiter
        task.cancel()
        assert waiter.cancelled()
        side.resume_writing()  # The cancelled waiter has not been detached yet.
        with pytest.raises(asyncio.CancelledError):
            await task
    assert side._drain_waiter is None

    async with blocked_drain(side) as task:
        assert side._drain_waiter is not waiter
        side.resume_writing()
        await task
    assert side._drain_waiter is None


async def test_concurrent_drain_is_rejected(relay):
    side, _, _ = relay()
    async with blocked_drain(side) as task:
        waiter = side._drain_waiter
        with pytest.raises(RuntimeError, match="already waiting"):
            await side.writer.drain()
        assert side._drain_waiter is waiter and not waiter.done()
        side.resume_writing()
        await task


async def test_connection_loss_with_cancelled_drain_waiter(relay):
    side, _, events = relay()
    async with blocked_drain(side) as task:
        task.cancel()
        assert side._drain_waiter.cancelled()
        side.connection_lost(ConnectionResetError("network error"))
        with pytest.raises(asyncio.CancelledError):
            await task
    assert side._drain_waiter is None
    assert events == [_RelayEvent.READY, _RelayEvent.LOST]


@pytest.mark.parametrize("network_error", [False, True], ids=["clean-loss", "network-error"])
async def test_connection_loss_wakes_blocked_drain_without_resume(relay, network_error):
    side, _, events = relay()
    loss = OSError("network error") if network_error else None
    async with blocked_drain(side) as task:
        side.connection_lost(loss)
        with pytest.raises(OSError if network_error else ConnectionResetError) as caught:
            await task
        if loss is not None:
            assert caught.value is loss
    assert side._drain_waiter is None
    assert side.lost and events == [_RelayEvent.READY, _RelayEvent.LOST]


async def test_write_guard_rejects_unready_and_closing_transport(relay):
    if os.environ.get("TELNETLIB3_EXPECT_OPTIMIZED") == "1" and sys.flags.optimize <= 0:
        pytest.fail("Optimized test run requires sys.flags.optimize > 0")

    side, _, _ = relay(on_transport=lambda side: False)
    with pytest.raises(RuntimeError, match="not ready"):
        side._check_write_open()

    side, transport, _ = relay()
    transport.close()
    with pytest.raises(ConnectionResetError):
        side._check_write_open()
    assert transport.writes == []
    with pytest.raises(ConnectionResetError):
        await side.writer.drain()


async def test_drain_rechecks_transport_after_wakeup(relay):
    side, transport, _ = relay()
    async with blocked_drain(side) as task:
        side.resume_writing()
        transport.close()
        with pytest.raises(ConnectionResetError):
            await task


async def test_relay_trace_does_not_format_payload(relay, monkeypatch, caplog):
    caplog.set_level(TRACE)
    caplog.set_level(TRACE, logger=stream_writer.__name__)
    relay_logger_name = f"{proxy.__name__}.writer"
    caplog.set_level(TRACE, logger=relay_logger_name)
    registered_relay_logger = logging.getLogger(relay_logger_name)
    dump = stream_writer.hexdump
    formatted = []

    def record_dump(data, prefix=""):
        formatted.append(data)
        return dump(data, prefix)

    monkeypatch.setattr(stream_writer, "hexdump", record_dump)
    client, client_transport, _ = relay()
    upstream, upstream_transport, _ = relay(server_side=False)
    ordinary = TelnetWriter(MockTransport(), client, client=True)
    ordinary.send_iac(b"control")
    assert formatted == [b"control"]
    assert "|control|" in caplog.text

    assert client.writer.log is not upstream.writer.log
    assert ordinary.log is logging.getLogger(stream_writer.__name__)
    for side in (client, upstream):
        logger = side.writer.log
        assert logger.level == logging.DEBUG and not logger.propagate
        assert logger is not registered_relay_logger
        assert not logger.isEnabledFor(TRACE)
    assert logging.getLogger().level == TRACE
    assert ordinary.log.level == registered_relay_logger.level == TRACE

    marker = b"wire\xff\xfb\x00"
    caplog.clear()
    client.writer.send_iac(marker)
    upstream.writer.send_iac(marker)
    assert formatted == [b"control"]
    assert not caplog.records
    assert client_transport.writes == upstream_transport.writes == [marker]


class SessionTransport(ReadingTransport):
    """Control when a fake transport confirms close."""

    def __init__(self, address, *, auto_lost=True):
        super().__init__()
        self.extra["peername"] = address
        self.auto_lost = auto_lost
        self.side = None
        self.close_calls = 0

    def attach(self, side):
        self.side = side
        side.connection_made(self)

    def close(self):
        super().close()
        self.close_calls += 1
        if self.auto_lost:
            asyncio.get_running_loop().call_soon(self.lose)

    def lose(self, exc=None):
        super().close()
        self.side.connection_lost(exc)


async def bounded(awaitable):
    return await asyncio.wait_for(awaitable, 2)


@pytest.fixture
async def make_session():
    sessions = []
    transports = []

    def make_transport(address=None, **options):
        transport = SessionTransport(address, **options)
        transports.append(transport)
        return transport

    def make(
        *,
        address=("127.0.0.1", 41000),
        client=None,
        upstream=("upstream.invalid", 23),
        candidates=None,
        **options,
    ):
        if client is None:
            client = make_transport(address)
            client.attach(
                _RelayProtocol(
                    server_side=True,
                    on_transport=lambda side: True,
                    on_event=lambda side, event: None,
                )
            )
        session = proxy.TelnetProxy._create(
            session_id="session-1",
            client=client.side,
            candidates=(upstream,) if candidates is None else candidates,
            **options,
        )
        sessions.append(session)
        return session, client

    try:
        yield make, make_transport
    finally:
        for session in sessions:
            session.close()
        for transport in transports:
            if transport.side is not None and not transport.side.lost:
                transport.lose()
        for session in sessions:
            await bounded(session.wait_closed())


async def test_public_session_api_and_creation_without_network_io(make_session, monkeypatch):
    from telnetlib3.proxy import TelnetProxy

    async def unexpected_dial(*args):
        pytest.fail("Creation must not start a connection")

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", unexpected_dial)
    make, _ = make_session
    session, client = make()
    assert proxy.__all__ == ("TelnetProxy",)
    assert type(session) is TelnetProxy
    assert session.session_id == "session-1"
    assert session.client_address == client.get_extra_info("peername")
    assert session.upstream_address is None
    assert not session.is_closing()
    session.close()
    await bounded(session.wait_closed())
    assert session.session_id == "session-1"
    assert session.is_closing()


@pytest.mark.parametrize("peername", [None, ("", 23), ("127.0.0.1", True), ("::1", 23, 1)])
async def test_invalid_client_peer_does_not_transfer_ownership(make_session, peername):
    make, make_transport = make_session
    events = []
    transport = make_transport(peername)
    transport.attach(
        _RelayProtocol(
            server_side=True,
            on_transport=lambda side: True,
            on_event=lambda side, event: events.append(event),
        )
    )
    with pytest.raises(ValueError, match="peer address"):
        make(client=transport)
    transport.lose()
    assert events == [_RelayEvent.READY, _RelayEvent.LOST]


async def test_client_transport_can_only_be_transferred_once(make_session):
    make, _ = make_session
    session, client = make()
    with pytest.raises(RuntimeError, match="already belongs to a session"):
        make(client=client)
    client.lose()
    await bounded(session.wait_closed())


@pytest.mark.parametrize("host", ["127.0.0.1", "::1"], ids=["ipv4", "ipv6"])
async def test_real_loopback_dial_and_addresses(monkeypatch, host):
    import errno

    loop = asyncio.get_running_loop()
    accepted_client = loop.create_future()
    accepted_upstream = loop.create_future()
    relaying = asyncio.Event()

    async def hold_relay(session):
        relaying.set()
        await asyncio.get_running_loop().create_future()

    monkeypatch.setattr(proxy.TelnetProxy, "_run_relay", hold_relay)

    def accept_upstream(reader, writer):
        accepted_upstream.set_result(writer)

    try:
        upstream = await asyncio.start_server(accept_upstream, host, 0)
    except OSError as exc:
        if host == "::1" and exc.errno in (errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL):
            pytest.skip("IPv6 loopback is unavailable")
        raise
    async with upstream:
        target = upstream.sockets[0].getsockname()

        def client_factory():
            return _RelayProtocol(
                server_side=True, on_transport=lambda side: True, on_event=accept_client
            )

        def accept_client(side, event):
            if event is _RelayEvent.READY:
                accepted_client.set_result(side)
            elif event is _RelayEvent.INIT_FAILED:
                side.transport.close()

        listener = await loop.create_server(client_factory, host, 0)
        async with listener:
            session = client_writer = None
            try:
                _, client_writer = await bounded(
                    asyncio.open_connection(*listener.sockets[0].getsockname()[:2])
                )
                client = await bounded(asyncio.shield(accepted_client))
                session = proxy.TelnetProxy._create(
                    session_id="real", client=client, candidates=((host, target[1]),)
                )
                assert session.client_address == client_writer.get_extra_info("sockname")
                session._start()
                await bounded(relaying.wait())
                upstream_writer = await bounded(asyncio.shield(accepted_upstream))
                assert session.upstream_address == upstream_writer.get_extra_info("sockname")
                assert session.upstream_address == target
                assert not session.is_closing()
                session.close()
                await bounded(session.wait_closed())
                assert session.upstream_address == target
            finally:
                if session is not None:
                    session.close()
                    await bounded(session.wait_closed())
                elif accepted_client.done():
                    accepted_client.result().transport.close()
                if client_writer is not None:
                    client_writer.close()
                    await bounded(client_writer.wait_closed())
                if accepted_upstream.done():
                    writer = accepted_upstream.result()
                    writer.close()
                    await bounded(writer.wait_closed())


@pytest.mark.parametrize("cancel", [False, True], ids=["ready", "cancelled-ready-wait"])
async def test_dial_waits_for_shielded_readiness_and_keeps_ipv6_tuple(
    make_session, monkeypatch, cancel
):
    make, make_transport = make_session
    address = ("fe80::a", 2323, 12, 4)
    session, _ = make(address=("fe80::b", 41000, 13, 5))
    upstream = make_transport(address, auto_lost=False)
    side = session._upstream_protocol
    resolve = side._resolve_ready
    relaying = asyncio.Event()
    attached = asyncio.Event()

    async def connect(factory, *args):
        assert factory() is side
        upstream.attach(side)
        attached.set()
        return upstream, side

    async def hold_relay():
        relaying.set()
        await asyncio.get_running_loop().create_future()

    monkeypatch.setattr(side, "_resolve_ready", lambda ready: None if ready else resolve(False))
    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    monkeypatch.setattr(session, "_run_relay", hold_relay)
    session._start()
    await bounded(attached.wait())
    await bounded(asyncio.shield(session._connect_task))
    await next_turn()
    assert session._state is proxy._SessionState.CONNECTING
    assert session.upstream_address == address
    assert session.client_address == ("fe80::b", 41000, 13, 5)
    assert not relaying.is_set() and not side.ready.done()
    if cancel:
        session.close()
        with pytest.raises(asyncio.CancelledError):
            await bounded(asyncio.shield(session._run_task))
        assert not side.ready.done()
        resolve(True)
        assert await bounded(asyncio.shield(side.ready))
        assert not relaying.is_set()
    else:
        resolve(True)
        await bounded(relaying.wait())
        assert session._state is proxy._SessionState.RELAYING
        with pytest.raises(RuntimeError, match="started again"):
            session._start()


async def test_connection_refused_only_dials_once(make_session, monkeypatch):
    make, _ = make_session
    session, _ = make()
    attempts = []
    failure = ConnectionRefusedError("upstream unavailable")

    async def connect(factory, *address):
        attempts.append(address)
        raise failure

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(session.wait_closed())
    assert attempts == [("upstream.invalid", 23)]
    assert session.upstream_address is None and session._close_error is failure


@pytest.mark.parametrize("mismatch", ["protocol", "transport"])
async def test_dial_rejects_mismatched_result(make_session, monkeypatch, mismatch):
    make, make_transport = make_session
    session, client = make()
    upstream = make_transport(("127.0.0.1", 23))

    async def connect(factory, *args):
        upstream.attach(factory())
        if mismatch == "transport":
            return client, upstream.side
        return upstream, asyncio.Protocol()

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(session.wait_closed())
    assert upstream.close_calls == client.close_calls == 1
    assert isinstance(session._close_error, RuntimeError)
    assert "different transport or protocol" in str(session._close_error)


@pytest.mark.parametrize("resist_cancel", [False, True], ids=["dns", "slow-cancellation"])
async def test_connect_deadline_includes_dns(make_session, monkeypatch, resist_cancel):
    make, _ = make_session
    session, _ = make(connect_timeout=0.15)
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    release = asyncio.Event()

    async def resolve(*args, **kwargs):
        entered.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            cancelled.set()
            if resist_cancel:
                await release.wait()
            raise

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolve)
    try:
        session._start()
        await bounded(entered.wait())
        assert not session.is_closing()
        await bounded(cancelled.wait())
        assert isinstance(session._close_error, asyncio.TimeoutError)
        if resist_cancel:
            assert session._state is proxy._SessionState.CLOSING
            assert not session._closed.done()
    finally:
        release.set()
        session.close()
        await bounded(session.wait_closed())
    assert session.upstream_address is None


@pytest.mark.parametrize("loss", [None, ConnectionResetError("client reset")])
async def test_client_loss_during_dial_tracks_late_registration_and_return(
    make_session, monkeypatch, loss
):
    make, make_transport = make_session
    session, client = make()
    upstream = make_transport(("127.0.0.1", 23), auto_lost=False)
    factory_called = asyncio.Event()
    attach = asyncio.Event()
    attached = asyncio.Event()
    return_dial = asyncio.Event()

    async def connect(factory, *args):
        side = factory()
        factory_called.set()
        await attach.wait()
        upstream.attach(side)
        attached.set()
        await return_dial.wait()
        return upstream, side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    try:
        session._start()
        await bounded(factory_called.wait())
        client.lose(loss)
        assert session.is_closing() and session._close_error is loss
        attach.set()
        await bounded(attached.wait())
        assert upstream.close_calls == 1
        assert await bounded(asyncio.shield(upstream.side.ready)) is False
        assert not session._closed.done()
        upstream.lose()
        await next_turn()
        assert not session._closed.done()
        return_dial.set()
        await bounded(session.wait_closed())
        assert session.upstream_address is None
        assert upstream.close_calls == 1
    finally:
        attach.set()
        return_dial.set()


@pytest.mark.parametrize("invalid_peer", [False, True], ids=["stream-init", "peername"])
async def test_upstream_setup_failure_keeps_transport_owned(
    make_session, monkeypatch, invalid_peer
):
    make, make_transport = make_session
    session, _ = make()
    actual = ("127.0.0.1", 24567)
    upstream = make_transport(None if invalid_peer else actual, auto_lost=False)
    failure = RuntimeError("writer setup failed")
    attached = asyncio.Event()

    def fail(*args, **kwargs):
        raise failure

    async def connect(factory, *args):
        upstream.attach(factory())
        attached.set()
        return upstream, upstream.side

    if not invalid_peer:
        monkeypatch.setattr(proxy, "TelnetWriter", fail)
    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(attached.wait())
    assert session.is_closing()
    assert session.upstream_address == (None if invalid_peer else actual)
    if invalid_peer:
        assert isinstance(session._close_error, ValueError)
    else:
        assert session._close_error is failure
    assert await bounded(asyncio.shield(upstream.side.ready)) is False
    assert not session._closed.done()
    upstream.lose()
    await bounded(session.wait_closed())


@pytest.mark.parametrize("cancel_task", [False, True], ids=["close", "cancel-task"])
async def test_close_or_cancel_before_first_work_step(make_session, monkeypatch, cancel_task):
    make, _ = make_session
    session, client = make()
    entered = False

    async def run():
        nonlocal entered
        entered = True

    monkeypatch.setattr(session, "_run", run)
    session._start()
    if cancel_task:
        session._run_task.cancel()
        session._run_task.cancel()
    else:
        session.close()
        cleanup = session._cleanup_task
        closing_at = session._closing_at
        session.close()
        assert session._cleanup_task is cleanup and session._closing_at == closing_at
    await bounded(session.wait_closed())
    assert not entered and client.close_calls == 1


async def test_wait_closed_requires_callback_and_survives_waiter_cancellation(make_session):
    make, make_transport = make_session
    client = make_transport(("127.0.0.1", 41000), auto_lost=False)
    client.attach(
        _RelayProtocol(
            server_side=True, on_transport=lambda side: True, on_event=lambda side, event: None
        )
    )
    session, _ = make(client=client)
    session.close()
    waiter = asyncio.create_task(session.wait_closed())
    await next_turn()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert client.close_calls == 1
    assert not session._closed.done()
    client.lose()
    assert not session._closed.done()
    await bounded(session.wait_closed())


@pytest.mark.skipif(
    not hasattr(asyncio, "eager_task_factory"), reason="requires eager task factory"
)
async def test_eager_task_factory_registers_tasks_before_running(make_session, monkeypatch):
    make, make_transport = make_session
    session, _ = make()
    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    executed = []
    relaying = asyncio.Event()

    def check_registration(method, field):
        original = getattr(session, method)

        async def run(*args):
            executed.append((field, getattr(session, field) is asyncio.current_task()))
            await original(*args)

        monkeypatch.setattr(session, method, run)

    for method, field in (
        ("_run", "_run_task"),
        ("_open_upstream", "_connect_task"),
        ("_cleanup", "_cleanup_task"),
    ):
        check_registration(method, field)

    async def connect(factory, *args):
        transport = make_transport(("127.0.0.1", 23))
        side = factory()
        transport.attach(side)
        return transport, side

    async def hold_relay():
        relaying.set()
        await asyncio.get_running_loop().create_future()

    monkeypatch.setattr(loop, "create_connection", connect)
    monkeypatch.setattr(session, "_run_relay", hold_relay)
    try:
        loop.set_task_factory(asyncio.eager_task_factory)
        session._start()
        await bounded(relaying.wait())
        session.close()
        await bounded(session.wait_closed())
    finally:
        loop.set_task_factory(previous_factory)
    assert executed == [("_run_task", True), ("_connect_task", True), ("_cleanup_task", True)]


@pytest.mark.parametrize("before_transfer", [False, True], ids=["during-dial", "provisional-owner"])
async def test_first_fin_survives_transfer_and_does_not_cancel_dial(
    make_session, monkeypatch, before_transfer
):
    make, make_transport = make_session
    provisional_events = []
    client = make_transport(("127.0.0.1", 41000))
    client.attach(
        _RelayProtocol(
            server_side=True,
            on_transport=lambda side: True,
            on_event=lambda side, event: provisional_events.append(event),
        )
    )
    if before_transfer:
        client.side.eof_received()
        await next_turn()
    session, _ = make(client=client)
    connected = asyncio.Event()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def connect(factory, *args):
        entered.set()
        await release.wait()
        transport = make_transport(("127.0.0.1", 23))
        transport.attach(factory())
        transport.side.eof_received()
        return transport, transport.side

    async def hold_relay():
        connected.set()
        await asyncio.get_running_loop().create_future()

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    monkeypatch.setattr(session, "_run_relay", hold_relay)
    try:
        session._start()
        await bounded(entered.wait())
        if not before_transfer:
            client.side.eof_received()
        deadline = client.side.first_fin_at + 30.0
        assert session._half_close_deadline == deadline
        assert session._state is proxy._SessionState.CONNECTING
        release.set()
        await bounded(connected.wait())
        assert session._half_close_deadline == deadline
        assert not session.is_closing()
    finally:
        release.set()
    expected = [_RelayEvent.READY, _RelayEvent.EOF] if before_transfer else [_RelayEvent.READY]
    assert provisional_events == expected


async def test_half_close_deadline_expires_during_connect(make_session, monkeypatch):
    make, _ = make_session
    session, client = make(half_close_timeout=0.1)
    entered = asyncio.Event()

    async def connect(factory, *args):
        entered.set()
        await asyncio.get_running_loop().create_future()

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(entered.wait())
    client.side.eof_received()
    assert not session.is_closing()
    await bounded(session.wait_closed())
    assert isinstance(session._close_error, asyncio.TimeoutError)
    assert "half-close" in str(session._close_error)


@asynccontextmanager
async def tcp_relay():
    loop = asyncio.get_running_loop()
    accepted = loop.create_future()

    def on_event(side, event):
        if event is _RelayEvent.READY:
            accepted.set_result(side)
        elif event is _RelayEvent.INIT_FAILED:
            side.transport.close()

    def client_factory():
        return _RelayProtocol(server_side=True, on_transport=lambda side: True, on_event=on_event)

    with socket.socket() as upstream_listener, socket.socket() as client:
        upstream_listener.bind(("127.0.0.1", 0))
        upstream_listener.listen()
        upstream_listener.setblocking(False)
        client.setblocking(False)
        listener = await loop.create_server(client_factory, "127.0.0.1", 0)
        async with listener:
            session = upstream = None
            try:
                await bounded(loop.sock_connect(client, listener.sockets[0].getsockname()))
                side = await bounded(asyncio.shield(accepted))
                session = proxy.TelnetProxy._create(
                    session_id="relay", client=side, candidates=(upstream_listener.getsockname(),)
                )
                session._start()
                upstream, _ = await bounded(loop.sock_accept(upstream_listener))
                upstream.setblocking(False)
                yield session, client, upstream
            finally:
                if session is not None:
                    session.close()
                elif accepted.done():
                    accepted.result().transport.close()
                client.close()
                if upstream is not None:
                    upstream.close()
                if session is not None:
                    await asyncio.wait_for(session.wait_closed(), 7)
                    assert all(task.done() for task in session._work_tasks())
                    assert all(session._transports.values())


async def send_fin(peer, fragments):
    loop = asyncio.get_running_loop()
    for data in fragments:
        await loop.sock_sendall(peer, data)
    peer.shutdown(socket.SHUT_WR)


async def receive(peer, size=None):
    loop = asyncio.get_running_loop()
    data = bytearray()
    while size is None or len(data) < size:
        limit = 65536 if size is None else min(65536, size - len(data))
        block = await loop.sock_recv(peer, limit)
        if not block:
            break
        data.extend(block)
    return bytes(data)


@pytest.mark.parametrize("client_first", [True, False], ids=["client-first", "upstream-first"])
async def test_real_wire_relay_preserves_tail_and_reply_after_fin(
    client_first, monkeypatch, caplog
):
    caplog.set_level(TRACE)
    caplog.set_level(TRACE, logger=stream_writer.__name__)

    def unexpected_dump(*args, **kwargs):
        pytest.fail("Relay must not format payload at TRACE")

    monkeypatch.setattr(stream_writer, "hexdump", unexpected_dump)
    binary = bytes(range(256))
    client_wire = (b"\x16\xff", b"\xfb\x00\xff\xff", binary, b"\xff\xfa\x18\xff")
    upstream_wire = (b"\xff\xfb\x56", b"\xff\xfa\x56\xff\xf0", zlib.compress(binary), b"\xff")
    async with tcp_relay() as (session, client, upstream):
        if client_first:
            first, second, wire, reply = client, upstream, client_wire, upstream_wire
        else:
            first, second, wire, reply = upstream, client, upstream_wire, client_wire
        await bounded(send_fin(first, wire))
        assert await bounded(receive(second)) == b"".join(wire)
        assert not session.is_closing()
        await bounded(send_fin(second, reply))
        assert await bounded(receive(first)) == b"".join(reply)
        await bounded(session.wait_closed())
        assert session._bytes_forwarded == [
            len(b"".join(client_wire)),
            len(b"".join(upstream_wire)),
        ]
    assert not any("send IAC" in record.message for record in caplog.records)


@pytest.mark.parametrize("direction", [0, 1], ids=["client-to-upstream", "upstream-to-client"])
async def test_real_backpressure_keeps_same_drain_blocked_during_reverse_io(direction, monkeypatch):
    paused = asyncio.Queue()
    loop = asyncio.get_running_loop()
    pause = _RelayProtocol.pause_writing

    def observe_pause(side):
        pause(side)
        if side is destination:
            loop.call_soon(publish_waiter)

    def publish_waiter():
        waiter = destination._drain_waiter
        if waiter is not None and not waiter.done():
            paused.put_nowait(waiter)

    async with tcp_relay() as (session, client, upstream):
        sender, receiver = (client, upstream) if direction == 0 else (upstream, client)
        destination = session._upstream_protocol if direction == 0 else session._client
        monkeypatch.setattr(_RelayProtocol, "pause_writing", observe_pause)
        block = bytes(range(256)) * 256
        fragments = (block,) * 512
        producer = asyncio.create_task(send_fin(sender, fragments))
        probes = []

        async def verify_reverse():
            while True:
                waiter = await paused.get()
                if waiter.done():
                    continue
                probe = b"reverse\r\n"
                await loop.sock_sendall(receiver, probe)
                assert await receive(sender, len(probe)) == probe
                probes.append(probe)
                if destination._drain_waiter is waiter and not waiter.done():
                    return

        try:
            await asyncio.wait_for(verify_reverse(), 5)
            receiver.shutdown(socket.SHUT_WR)
            assert await asyncio.wait_for(receive(receiver), 7) == b"".join(fragments)
            await bounded(asyncio.shield(producer))
            assert await bounded(receive(sender)) == b""
            await bounded(session.wait_closed())
            expected = [len(b"".join(probes)), len(block) * len(fragments)]
            assert session._bytes_forwarded == (expected[::-1] if direction == 0 else expected)
        finally:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)


async def test_real_tcp_reset_closes_session_without_fin():
    async with tcp_relay() as (session, client, upstream):
        # Confirm both pumps are active before using an abortive close on the raw peer.
        await bounded(asyncio.get_running_loop().sock_sendall(client, b"before reset"))
        assert await bounded(receive(upstream, 12)) == b"before reset"
        linger = struct.pack("HH" if sys.platform == "win32" else "ii", 1, 0)
        upstream.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
        upstream.close()
        await bounded(session.wait_closed())
        side = session._upstream_protocol
        assert isinstance(side.loss, ConnectionResetError)
        assert not side.received_eof
        assert await bounded(receive(client)) == b""


@pytest.mark.parametrize("outcome", ["resume", "deadline", "unsupported", "cancel"])
@pytest.mark.parametrize("reverse", [False, True], ids=["upstream-writer", "client-writer"])
async def test_fin_during_blocked_relay_drain(make_session, monkeypatch, outcome, reverse):
    make, make_transport = make_session
    session, client = make(half_close_timeout=0.15 if outcome == "deadline" else 30.0)
    upstream = make_transport(("127.0.0.1", 23))
    blocked = asyncio.Event()
    sent_fin = asyncio.Event()
    transport = client if reverse else upstream
    destination = session._client if reverse else session._upstream_protocol
    source = session._upstream_protocol if reverse else session._client
    drain = destination._drain_helper

    async def observe_drain():
        blocked.set()
        await drain()

    def write_eof():
        assert transport.writes == [b"tail\xff"]
        sent_fin.set()

    transport.can_write_eof = lambda: outcome != "unsupported"
    transport.write_eof = write_eof
    monkeypatch.setattr(destination, "_drain_helper", observe_drain)

    async def connect(factory, *args):
        upstream.attach(factory())
        destination.pause_writing()
        source.data_received(b"tail\xff")
        return upstream, upstream.side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(blocked.wait())
    assert destination._drain_waiter is not None
    source.eof_received()
    assert not sent_fin.is_set() and not session.is_closing()
    if outcome in ("resume", "unsupported"):
        destination.resume_writing()
    if outcome == "resume":
        await bounded(sent_fin.wait())
        assert not session.is_closing()
        session.close()
    elif outcome == "cancel":
        session._relay_tasks[int(reverse)].cancel()
        session._relay_tasks[int(reverse)].cancel()
    await bounded(session.wait_closed())
    assert destination._drain_waiter is None
    assert sent_fin.is_set() == (outcome == "resume")
    if outcome == "deadline":
        assert isinstance(session._close_error, asyncio.TimeoutError)
    if outcome == "unsupported":
        assert isinstance(session._close_error, NotImplementedError)


@pytest.mark.parametrize("confirm_on_abort", [False, True], ids=["late-confirmation", "abort"])
async def test_close_budget_and_late_confirmation(
    make_session, monkeypatch, caplog, confirm_on_abort
):
    make, make_transport = make_session
    client = make_transport(("127.0.0.1", 41000), auto_lost=False)
    client.attach(
        _RelayProtocol(
            server_side=True, on_transport=lambda side: True, on_event=lambda side, event: None
        )
    )
    session, _ = make(client=client, close_timeout=0.05)
    aborted = asyncio.Event()
    monkeypatch.setattr(proxy, "_ABORT_GRACE", 0.1)
    loop = asyncio.get_running_loop()

    def abort():
        assert client.close_calls == 1
        assert client.is_closing()
        aborted.set()
        if confirm_on_abort:
            loop.call_soon(client.lose)

    client.abort = abort
    session.close()
    first = asyncio.create_task(session.wait_closed())
    second = asyncio.create_task(session.wait_closed())
    try:
        await bounded(aborted.wait())
        if confirm_on_abort:
            await bounded(asyncio.gather(first, second))
        else:
            for result in await bounded(asyncio.gather(first, second, return_exceptions=True)):
                assert isinstance(result, asyncio.TimeoutError)
                assert str(result) == "Relay shutdown was not confirmed"
            assert session.is_closing() and not session._closed.done()
            assert "unconfirmed transports: client" in caplog.text
            client.lose()
            assert not session._closed.done()
            await next_turn()
            await bounded(session.wait_closed())
        assert session._state is proxy._SessionState.CLOSED
    finally:
        for task in (first, second):
            task.cancel()
        await asyncio.gather(first, second, return_exceptions=True)


async def test_transport_returned_after_close_budget_is_aborted(make_session, monkeypatch):
    make, make_transport = make_session
    session, _ = make(close_timeout=0.05)
    upstream = make_transport(("127.0.0.1", 23), auto_lost=False)
    in_factory = asyncio.Event()
    release = asyncio.Event()
    aborted = asyncio.Event()
    monkeypatch.setattr(proxy, "_ABORT_GRACE", 0.1)

    def abort():
        aborted.set()
        upstream.lose()

    upstream.abort = abort

    async def connect(factory, *args):
        side = factory()
        in_factory.set()
        await release.wait()
        upstream.attach(side)
        return upstream, side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    try:
        session._start()
        await bounded(in_factory.wait())
        session.close()
        with pytest.raises(asyncio.TimeoutError, match="shutdown was not confirmed"):
            await bounded(session.wait_closed())
        assert not session._closed.done()
        release.set()
        await bounded(aborted.wait())
        await next_turn()
        await bounded(session.wait_closed())
        assert upstream.close_calls == 0 and session.upstream_address is None
    finally:
        release.set()


@pytest.mark.parametrize("immediate_loss", [True, False], ids=["on-write", "after-write"])
async def test_forwarded_bytes_account_for_local_write(make_session, monkeypatch, immediate_loss):
    make, make_transport = make_session
    session, _ = make()
    upstream = make_transport(("127.0.0.1", 23))
    payload = b"wire\xff"
    written = asyncio.Event()
    write = upstream.write

    def write_and_observe(data):
        write(data)
        if immediate_loss:
            upstream.lose(ConnectionResetError())
        written.set()

    upstream.write = write_and_observe

    async def connect(factory, *args):
        upstream.attach(factory())
        upstream.side.pause_writing()
        session._client.data_received(payload)
        return upstream, upstream.side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", connect)
    session._start()
    await bounded(written.wait())
    if not immediate_loss:
        assert upstream.side._drain_waiter is not None
        upstream.lose(ConnectionResetError())
    await bounded(session.wait_closed())
    assert upstream.writes == [payload]
    assert session._bytes_forwarded == [0 if immediate_loss else len(payload), 0]


_PRIMARY = (("upstream-a.invalid", 23), ("upstream-b.invalid", 23))
_BACKUP = (("backup-a.invalid", 23), ("backup-b.invalid", 23))


@pytest.mark.parametrize(
    "options",
    [
        {"upstreams": []},
        {"upstreams": [("", 23)]},
        {"upstreams": [("localhost", 0)]},
        {"upstreams": [("localhost", 65536)]},
        {"upstreams": [("localhost", True)]},
        {"upstreams": [_PRIMARY[0], _PRIMARY[0]]},
        {"backup_upstreams": [_PRIMARY[0]]},
        {"backup_upstreams": [_BACKUP[0], _BACKUP[0]]},
        {"host": ""},
        {"port": -1},
        {"port": True},
        {"max_sessions": False},
        {"max_sessions": 0},
        {"max_sessions": 1.5},
        {"load_balance": "first"},
        {"connect_timeout": float("inf")},
        {"close_timeout": float("nan")},
        {"half_close_timeout": 0},
        {"connect_timeout": True},
    ],
)
def test_proxy_server_rejects_invalid_configuration(options):
    with pytest.raises(ValueError):
        ProxyServer(**{"upstreams": _PRIMARY, **options})


async def test_proxy_server_close_before_start_and_one_loop():
    server = ProxyServer(upstreams=_PRIMARY)
    assert not server.is_serving() and server.addresses == () and server.get_sessions() == ()
    assert not server.close_session("missing")
    with pytest.raises(RuntimeError, match="has not started"):
        await server.wait_closed()
    server.close()
    server.close()
    await server.wait_closed()
    with pytest.raises(RuntimeError, match="cannot be started again"):
        await server.start()

    def other_loop():
        async def check():
            for operation in (server.get_sessions, server.close, server.is_serving):
                with pytest.raises(RuntimeError, match="different event loop"):
                    operation()
            with pytest.raises(RuntimeError, match="different event loop"):
                await server.wait_closed()

        asyncio.run(check())

    await bounded(asyncio.get_running_loop().run_in_executor(None, other_loop))


@asynccontextmanager
async def running_proxy(upstreams=_PRIMARY, **options):
    server = ProxyServer(upstreams=upstreams, port=0, **options)
    await bounded(server.start())
    try:
        yield server
    finally:
        server.close()
        await asyncio.wait_for(server.wait_closed(), 7)


@pytest.mark.parametrize("balance", ["round_robin", "random"])
async def test_proxy_server_candidate_order_and_unavailable_upstreams(monkeypatch, balance):
    calls = asyncio.Queue()
    loop = asyncio.get_running_loop()
    primary = list(_PRIMARY)
    backups = list(_BACKUP)
    sampled = []

    def reverse_sample(population, count):
        sampled.append(tuple(population))
        assert count == len(population)
        return list(reversed(population))

    async def reject(factory, host, port):
        calls.put_nowait((host, port))
        raise ConnectionRefusedError(errno.ECONNREFUSED, "dial refused")

    monkeypatch.setattr("telnetlib3.proxy_server.random.sample", reverse_sample)
    async with running_proxy(primary, backup_upstreams=backups, load_balance=balance) as server:
        primary.clear()
        backups.reverse()
        address = server.addresses[0]
        with monkeypatch.context() as patch:
            patch.setattr(loop, "create_connection", reject)
            for index in range(3):
                with socket.socket() as peer:
                    peer.setblocking(False)
                    await bounded(loop.sock_connect(peer, address))
                    received = [await bounded(calls.get()) for _ in range(4)]
                    if balance == "random" or index == 1:
                        assert received == [*_PRIMARY[::-1], *_BACKUP]
                    else:
                        assert received == [*_PRIMARY, *_BACKUP]
                    assert await bounded(receive(peer)) == b""
            assert calls.empty()
        assert sampled == ([_PRIMARY] * 3 if balance == "random" else [])


async def test_proxy_server_real_failover_and_parallel_wire_sessions():
    loop = asyncio.get_running_loop()
    with socket.socket() as refused, socket.socket() as backup:
        for sock in (refused, backup):
            sock.bind(("127.0.0.1", 0))
            sock.setblocking(False)
        backup.listen()
        async with running_proxy(
            (refused.getsockname(),), backup_upstreams=(backup.getsockname(),), max_sessions=2
        ) as server:
            address = server.addresses[0]
            with socket.socket() as first, socket.socket() as second:
                for peer in (first, second):
                    peer.setblocking(False)
                await bounded(loop.sock_connect(first, address))
                upstream_a, _ = await asyncio.wait_for(loop.sock_accept(backup), 8)
                with upstream_a:
                    await bounded(loop.sock_connect(second, address))
                    upstream_b, _ = await asyncio.wait_for(loop.sock_accept(backup), 8)
                    with upstream_b:
                        snapshot = server.get_sessions()
                        assert len(snapshot) == 2
                        assert len({session.session_id for session in snapshot}) == 2
                        with pytest.raises(RuntimeError, match="cannot be started again"):
                            await server.start()
                        for offset, (peer, upstream) in enumerate(
                            ((first, upstream_a), (second, upstream_b))
                        ):
                            upstream.setblocking(False)
                            request = bytes(range(256)) + bytes((offset,)) + b"\xff\xfb\x00"
                            reply = b"\xff\xfa\x56\xff\xf0" + bytes((offset,)) + b"\xff\xff"
                            await bounded(send_fin(peer, (request,)))
                            assert await bounded(receive(upstream)) == request
                            if offset == 0:
                                with socket.socket() as overflow:
                                    overflow.setblocking(False)
                                    await bounded(loop.sock_connect(overflow, address))
                                    assert await bounded(receive(overflow)) == b""
                                assert server.get_sessions() == snapshot
                            await bounded(send_fin(upstream, (reply,)))
                            assert await bounded(receive(peer)) == reply
                        await bounded(asyncio.gather(*(s.wait_closed() for s in snapshot)))
                        assert server.get_sessions() == ()


@pytest.mark.parametrize(
    "error, retry",
    [
        (socket.gaierror(socket.EAI_NONAME, "DNS failed"), True),
        (OSError(errno.EHOSTUNREACH, "host unreachable"), True),
        (OSError(errno.EMFILE, "local descriptors exhausted"), False),
        (OSError(errno.ENOBUFS, "local buffers exhausted"), False),
        (OSError("Multiple exceptions: cannot be classified"), False),
        (ValueError("invalid dial"), False),
    ],
)
async def test_failover_classifies_pre_tcp_errors(make_session, monkeypatch, error, retry):
    make, _ = make_session
    session, _ = make(candidates=_PRIMARY)
    attempts = []

    async def dial(factory, host, port):
        attempts.append((host, port))
        raise error

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    session._start()
    await bounded(session.wait_closed())
    assert attempts == list(_PRIMARY if retry else _PRIMARY[:1])
    assert session._close_error is error


@pytest.mark.skipif(not hasattr(builtins, "ExceptionGroup"), reason="requires exception groups")
@pytest.mark.parametrize("local_failure", [False, True])
async def test_all_errors_used_only_when_supported(make_session, monkeypatch, local_failure):
    make, _ = make_session
    session, _ = make(candidates=_PRIMARY)
    attempts = []
    failures = [OSError(errno.ECONNREFUSED, "refused"), OSError(errno.ENETUNREACH, "unreachable")]
    if local_failure:
        failures.append(OSError(errno.ENOMEM, "local memory"))

    async def dial(factory, host, port, *, all_errors=False):
        attempts.append(((host, port), all_errors))
        raise builtins.ExceptionGroup("dial", failures)

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    session._start()
    await bounded(session.wait_closed())
    expected = _PRIMARY[:1] if local_failure else _PRIMARY
    assert attempts == [(address, True) for address in expected]


async def test_never_fails_over_after_tcp_success(make_session, monkeypatch):
    make, make_transport = make_session
    session, _ = make(candidates=_PRIMARY)
    attempts = []
    transport = make_transport(("127.0.0.1", 23))
    failure = OSError(errno.ECONNRESET, "failure after TCP connect")

    async def dial(factory, host, port):
        attempts.append((host, port))
        transport.attach(factory())
        raise failure

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    session._start()
    await bounded(session.wait_closed())
    assert attempts == [_PRIMARY[0]]
    assert session._close_error is failure
    assert session.upstream_address == transport.get_extra_info("peername")


@pytest.mark.parametrize("exhaust_budget", [False, True])
async def test_failover_waits_for_timed_out_attempt_cleanup(
    make_session, monkeypatch, exhaust_budget
):
    make, make_transport = make_session
    session, _ = make(candidates=_PRIMARY, connect_timeout=0.1)
    late_transport = make_transport(("127.0.0.1", 23), auto_lost=False)
    attempts = []
    attached = asyncio.Event()
    resume = asyncio.Event()
    if exhaust_budget:
        monkeypatch.setattr(proxy, "_CONNECT_BUDGET", 0.25)

    async def dial(factory, host, port):
        attempts.append((host, port))
        if (host, port) == _PRIMARY[1]:
            raise OSError(errno.ECONNREFUSED, "backup refused")
        try:
            await resume.wait()
        except asyncio.CancelledError:
            late_transport.attach(factory())
            attached.set()
            return late_transport, late_transport.side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    try:
        session._start()
        await bounded(attached.wait())
        assert late_transport.close_calls == 1
        assert attempts == [_PRIMARY[0]]
        if exhaust_budget:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(session.wait_closed(), 0.35)
            assert session.is_closing() and not session._closed.done()
            assert str(session._close_error) == "Upstream connection budget expired"
        late_transport.lose()
        assert attempts == [_PRIMARY[0]]
        await bounded(session.wait_closed())
        assert attempts == list(_PRIMARY[:1] if exhaust_budget else _PRIMARY)
    finally:
        resume.set()


async def test_proxy_server_slots_held_until_actual_cleanup(monkeypatch):
    loop = asyncio.get_running_loop()
    pending = asyncio.Event()
    actual_dial = loop.create_connection

    async def connect(factory, host, port):
        if (host, port) in _PRIMARY:
            pending.set()
            await loop.create_future()
        return await actual_dial(factory, host, port)

    async with running_proxy(max_sessions=1) as server:
        address = server.addresses[0]
        monkeypatch.setattr(loop, "create_connection", connect)
        with socket.socket() as first, socket.socket() as second:
            for peer in (first, second):
                peer.setblocking(False)
            await bounded(loop.sock_connect(first, address))
            await bounded(pending.wait())
            (session,) = server.get_sessions()
            assert session._state is proxy._SessionState.CONNECTING
            assert server._next_upstream == 1
            await bounded(loop.sock_connect(second, address))
            assert await bounded(receive(second)) == b""
            assert server.get_sessions() == (session,) and server._next_upstream == 1
            assert server.close_session(session.session_id)
            assert server.get_sessions() == (session,)
            assert server.close_session(session.session_id)
            await bounded(session.wait_closed())
            assert not server.close_session(session.session_id)
        pending.clear()
        with socket.socket() as third:
            third.setblocking(False)
            await bounded(loop.sock_connect(third, address))
            await bounded(pending.wait())
            (next_session,) = server.get_sessions()
            assert next_session._candidates == _PRIMARY[::-1]
            assert next_session.session_id != session.session_id


@pytest.mark.parametrize("caller_cancelled", [False, True], ids=["close", "caller-cancel"])
async def test_proxy_server_closes_late_listener_from_startup(monkeypatch, caller_cancelled):
    server = ProxyServer(upstreams=_PRIMARY, port=0)
    bind_listeners = server._bind_listeners
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    release = asyncio.Event()
    listeners = []

    async def delayed():
        entered.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()
        bound_sockets = await bind_listeners()
        listeners.extend(bound_sockets)
        return bound_sockets

    monkeypatch.setattr(server, "_bind_listeners", delayed)
    starting = asyncio.create_task(server.start())
    try:
        await bounded(entered.wait())
        with pytest.raises(RuntimeError, match="cannot be started again"):
            await server.start()
        if caller_cancelled:
            starting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await bounded(starting)
        else:
            server.close()
            with pytest.raises(RuntimeError, match="closed during startup"):
                await bounded(starting)
        await bounded(cancelled.wait())
        assert not server._closed.done() and not server.is_serving()
        release.set()
        await bounded(server.wait_closed())
        assert len(listeners) == 1 and listeners[0].fileno() == -1
    finally:
        release.set()
        server.close()
        await asyncio.gather(starting, return_exceptions=True)
        await bounded(server.wait_closed())


async def test_proxy_server_preserves_bind_error(monkeypatch):
    failure = OSError(errno.EADDRINUSE, "listener address in use")

    async def fail(*args, **kwargs):
        raise failure

    server = ProxyServer(upstreams=_PRIMARY, port=0)
    monkeypatch.setattr(server, "_bind_listeners", fail)
    with pytest.raises(OSError) as exc:
        await server.start()
    assert exc.value is failure
    await bounded(server.wait_closed())


async def test_proxy_server_start_task_cancellation_closes_server(monkeypatch):
    async def cancel(*args, **kwargs):
        raise asyncio.CancelledError

    server = ProxyServer(upstreams=_PRIMARY, port=0)
    monkeypatch.setattr(server, "_bind_listeners", cancel)
    with pytest.raises(asyncio.CancelledError):
        await bounded(server.start())
    await bounded(server.wait_closed())


async def test_proxy_server_partial_initialization_retains_reserved_slot(monkeypatch):
    async with running_proxy(max_sessions=1) as server:
        broken = SessionTransport(("127.0.0.1", 40100), auto_lost=False)
        refused = SessionTransport(("127.0.0.1", 40101), auto_lost=False)

        def fail(*args, **kwargs):
            raise RuntimeError("reader initialization failed")

        try:
            with monkeypatch.context() as patch:
                patch.setattr(proxy, "TelnetReader", fail)
                broken.attach(server._make_client())
            refused.attach(server._make_client())
            assert server.get_sessions() == ()
            assert broken.close_calls == refused.close_calls == 1
            assert server._reservations == {broken.side}
            assert server._next_upstream == 0
        finally:
            refused.lose()
            broken.lose()
        assert server._reservations == {broken.side}
        await next_turn()
        assert not server._reservations and not server._pending


async def test_proxy_server_shutdown_keeps_unconfirmed_sessions(monkeypatch):
    loop = asyncio.get_running_loop()
    dial_started = asyncio.Queue()
    # Keep both the session and server shutdown deadlines short.
    monkeypatch.setattr(proxy, "_ABORT_GRACE", 0.1)
    monkeypatch.setattr("telnetlib3.proxy_server._ABORT_GRACE", 0.1)

    async def dial(factory, host, port):
        dial_started.put_nowait((host, port))
        await loop.create_future()

    monkeypatch.setattr(loop, "create_connection", dial)
    async with running_proxy(close_timeout=0.05, max_sessions=2) as server:
        clients = [
            SessionTransport(("127.0.0.1", 40100 + index), auto_lost=False) for index in range(2)
        ]
        for transport in clients:
            transport.abort = lambda: None
            transport.attach(server._make_client())
        try:
            await bounded(dial_started.get())
            await bounded(dial_started.get())
            snapshot = server.get_sessions()
            server.close()
            cleanup = server._cleanup_task
            server.close()
            assert server._cleanup_task is cleanup
            assert server.addresses == () and not server.is_serving()
            assert all(session.is_closing() for session in snapshot)
            with pytest.raises(asyncio.TimeoutError, match="shutdown was not confirmed"):
                await bounded(server.wait_closed())
            assert all(transport.close_calls == 1 for transport in clients)
            assert server.get_sessions() == snapshot
            clients[0].lose()
            await bounded(asyncio.shield(snapshot[0]._closed))
            await bounded(snapshot[0].wait_closed())
            await next_turn()
            assert server.get_sessions() == snapshot[1:]
            assert not server._closed.done()
        finally:
            for transport in clients:
                if not transport.side.lost:
                    transport.lose()
            await bounded(asyncio.shield(server._closed))
        await bounded(server.wait_closed())
        assert server.get_sessions() == ()
        assert server._start_task.done() and server._cleanup_task.done()
        assert all(task.done() for session in snapshot for task in session._work_tasks())


@pytest.mark.parametrize("backend", ["SelectorEventLoop", "ProactorEventLoop"])
def test_proxy_server_late_real_accept_callback_on_shutdown(monkeypatch, backend):
    factory = getattr(asyncio, backend, None)
    if factory is None:
        pytest.skip(f"{backend} unavailable")

    async def race():
        loop = asyncio.get_running_loop()
        server = ProxyServer(upstreams=_PRIMARY, port=0)
        make_client = server._make_client
        reserve = server._reserve
        admitted = []
        protocols = []

        def instrumented_factory():
            side = make_client()
            protocols.append(side)
            # The backend queues connection_made after protocol_factory returns.
            loop.call_soon(server.close)
            return side

        def observe_reserve(side):
            admitted.append((server.is_serving(), reserve(side), server._closed.done()))
            return admitted[-1][1]

        monkeypatch.setattr(server, "_make_client", instrumented_factory)
        monkeypatch.setattr(server, "_reserve", observe_reserve)
        await bounded(server.start())
        try:
            with socket.socket() as peer:
                peer.setblocking(False)
                await bounded(loop.sock_connect(peer, server.addresses[0]))
                assert await bounded(receive(peer)) == b""
                await bounded(server.wait_closed())
                assert admitted == [(False, False, False)]
                assert len(protocols) == 1 and protocols[0].lost
                assert not server._pending and server.get_sessions() == ()
        finally:
            server.close()
            await bounded(server.wait_closed())

    loop = factory()
    try:
        loop.run_until_complete(race())
    finally:
        loop.close()


@pytest.mark.parametrize("backend", ["SelectorEventLoop", "ProactorEventLoop"])
def test_proxy_server_shutdown_before_accepted_socket_factory(monkeypatch, backend):
    factory = getattr(asyncio, backend, None)
    if factory is None:
        pytest.skip(f"{backend} unavailable")

    async def race():
        loop = asyncio.get_running_loop()
        server = ProxyServer(upstreams=_PRIMARY, port=0, close_timeout=0.05)
        accepted = []
        errors = []
        loop.set_debug(True)

        def report_error(loop, context):
            errors.append(type(context.get("exception")).__name__)
            loop.default_exception_handler(context)

        loop.set_exception_handler(report_error)
        if backend == "SelectorEventLoop":
            accept = loop._sock_accept

            def intercept(future, listener):
                accept(future, listener)
                if future.done() and not future.cancelled():
                    conn, _ = future.result()
                    accepted.append(conn)
                    server.close()

            monkeypatch.setattr(loop, "_sock_accept", intercept)
        else:
            accept = loop._proactor.accept

            def close_before_factory(future):
                if not future.cancelled():
                    conn, _ = future.result()
                    accepted.append(conn)
                    server.close()

            def intercept(listener):
                future = accept(listener)
                # The accept worker's wakeup follows this callback.
                future.add_done_callback(close_before_factory)
                return future

            monkeypatch.setattr(loop._proactor, "accept", intercept)

        await bounded(server.start())
        try:
            with socket.socket() as peer:
                peer.setblocking(False)
                await bounded(loop.sock_connect(peer, server.addresses[0]))
                try:
                    await bounded(server.wait_closed())
                except asyncio.TimeoutError as exc:
                    pytest.fail(
                        f"{exc}; state={server._state.name}; "
                        f"pending={list(server._pending.values())!r}; "
                        f"listener tasks={len(server._accept_tasks)}; "
                        f"accepted sockets open={[conn.fileno() != -1 for conn in accepted]}; "
                        f"loop errors={errors}",
                        pytrace=False,
                    )
                assert len(accepted) == 1 and accepted[0].fileno() == -1
                assert await bounded(receive(peer)) == b""
                assert not errors
                assert not server._pending and not server.get_sessions()
                assert server._state.name == "CLOSED"
                assert server.get_stats()["rejected"] == {"limit": 0, "not_serving": 1}
                assert server._start_task.done() and server._cleanup_task.done()
                assert not (asyncio.all_tasks() - {asyncio.current_task()})
        finally:
            server.close()
            # Test-owned references must not keep leaked sockets alive after reporting.
            for conn in accepted:
                conn.close()

    loop = factory()
    try:
        loop.run_until_complete(race())
    finally:
        loop.close()


@pytest.mark.parametrize("backend", ["SelectorEventLoop", "ProactorEventLoop"])
def test_proxy_server_cancels_idle_accept_on_shutdown(backend):
    factory = getattr(asyncio, backend, None)
    if factory is None:
        pytest.skip(f"{backend} unavailable")

    async def race():
        server = ProxyServer(upstreams=_PRIMARY, port=0)
        await bounded(server.start())
        await next_turn()
        ((listener, accept_task),) = server._accept_tasks.items()
        try:
            assert listener in server._accepting
        finally:
            server.close()
            await bounded(server.wait_closed())
        assert listener.fileno() == -1 and accept_task.cancelled()
        assert not server._accept_tasks and not server._pending
        assert not (asyncio.all_tasks() - {asyncio.current_task()})

    loop = factory()
    try:
        loop.run_until_complete(race())
    finally:
        loop.close()


async def test_proxy_server_tracks_factory_already_queued_at_close(monkeypatch):
    loop = asyncio.get_running_loop()
    connect_accepted_socket = loop.connect_accepted_socket
    transferring = asyncio.Event()
    release = asyncio.Event()
    accepted = []

    async def delayed(factory, conn):
        accepted.append(conn)
        transferring.set()
        await release.wait()
        return await connect_accepted_socket(factory, conn)

    monkeypatch.setattr(loop, "connect_accepted_socket", delayed)
    async with running_proxy() as server:
        with socket.socket() as peer:
            peer.setblocking(False)
            await bounded(loop.sock_connect(peer, server.addresses[0]))
            await bounded(transferring.wait())
            server.close()
            waiter = asyncio.create_task(server.wait_closed())
            try:
                await next_turn()
                assert not server._closed.done() and accepted[0].fileno() != -1
                assert server._next_upstream == 0
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
            finally:
                release.set()
            await bounded(server.wait_closed())
            assert await bounded(receive(peer)) == b""
            assert accepted[0].fileno() == -1
            assert not (server._pending or server._accept_tasks or server.get_sessions())


async def test_proxy_server_closes_raw_socket_when_transport_creation_fails(monkeypatch):
    loop = asyncio.get_running_loop()
    accepted = []

    async def fail(factory, conn):
        accepted.append(conn)
        raise OSError("transport setup failed")

    monkeypatch.setattr(loop, "connect_accepted_socket", fail)
    async with running_proxy() as server:
        with socket.socket() as peer:
            peer.setblocking(False)
            await bounded(loop.sock_connect(peer, server.addresses[0]))
            assert await bounded(receive(peer)) == b""
            assert len(accepted) == 1 and accepted[0].fileno() == -1
            assert not server._pending and server.get_sessions() == ()
            assert server.is_serving()


async def test_stats_snapshot_counts_sessions_once_and_keeps_confirmed_lifetime(monkeypatch):
    observed = []
    async with running_proxy() as server:
        closed = server._session_closed

        def delayed_callback(session):
            observed.append(session)

        async def dial(factory, host, port):
            await asyncio.get_running_loop().create_future()

        monkeypatch.setattr(server, "_session_closed", delayed_callback)
        monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
        client = SessionTransport(("127.0.0.1", 40100))
        client.attach(server._make_client())
        (session,) = server.get_sessions()
        # Existing relay tests exercise the byte accounting itself.
        session._bytes_forwarded[:] = [19, 41]
        try:
            snapshot = server.get_stats()
            assert snapshot["sessions"]["active"] == 1
            assert snapshot["bytes"] == {"client_to_upstream": 19, "upstream_to_client": 41}
            live = snapshot["sessions"]["live"]
            assert live[0]["id"] == session.session_id and live[0]["lifetime_seconds"] >= 0
            live[0]["bytes"]["client_to_upstream"] = 0
            snapshot["rejected"]["limit"] = 99
            snapshot["connect"]["succeeded"]["count"] = 99
            assert server.get_stats()["sessions"]["live"][0]["bytes"]["client_to_upstream"] == 19
            assert server.get_stats()["rejected"]["limit"] == 0
            assert server.get_stats()["connect"]["succeeded"]["count"] == 0

            session.close()
            await bounded(session.wait_closed())
            await next_turn()
            assert observed == [session] and server.get_sessions() == (session,)
            before_fold = server.get_stats()
            assert all(
                before_fold["connect"][outcome]["count"] == 0
                for outcome in ("succeeded", "failed", "cancelled")
            )
            assert before_fold["sessions"] == {
                "active": 0,
                "completed": 1,
                "live": [],
                "completed_lifetime_seconds_total": session._closed_at - session._admitted_at,
            }
            assert json.loads(json.dumps(before_fold, allow_nan=False)) == before_fold
            closed(observed.pop())
            assert server.get_stats() == before_fold
        finally:
            session.close()
            await bounded(session.wait_closed())
            await next_turn()
            for finished in observed:
                closed(finished)


@pytest.mark.parametrize("outcome", ["failed", "cancelled"])
async def test_stats_records_timeout_or_cancel_once_before_late_dial(monkeypatch, outcome):
    began = asyncio.Event()
    cancelled = asyncio.Event()
    release = asyncio.Event()
    upstream = SessionTransport(("127.0.0.1", 23))

    async def dial(factory, host, port):
        began.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()
        upstream.attach(factory())
        return upstream, upstream.side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    timeout = 0.1 if outcome == "failed" else 10.0
    async with running_proxy(_PRIMARY[:1], connect_timeout=timeout) as server:
        client = SessionTransport(("127.0.0.1", 40100))
        client.attach(server._make_client())
        (session,) = server.get_sessions()
        try:
            await bounded(began.wait())
            if outcome == "cancelled":
                assert server.close_session(session.session_id)
            await bounded(cancelled.wait())
            recorded = server.get_stats()["connect"]
            assert recorded[outcome]["count"] == 1
            latency = recorded[outcome]["latency_seconds_total"]
            if outcome == "failed":
                assert latency > 0
            else:
                # The start and cancellation may share the same monotonic clock tick.
                assert latency >= 0
            assert recorded["succeeded"]["count"] == 0
        finally:
            release.set()
        await bounded(session.wait_closed())
        assert server.get_stats()["connect"] == recorded
        assert upstream.side.lost and upstream.close_calls == 1


async def test_stats_attempt_latency_uses_the_difference_between_clock_readings(
    make_session, monkeypatch
):
    make, _ = make_session
    outcomes = []
    session, _ = make(on_attempt=lambda *outcome: outcomes.append(outcome))
    with monkeypatch.context() as patch:
        session._attempt_started_at = 17.0
        patch.setattr(asyncio.get_running_loop(), "time", lambda: 17.25)
        session._record_attempt("cancelled")
        session._record_attempt("succeeded")
    assert outcomes == [("cancelled", 0.25)]


async def test_stats_failover_and_setup_error_are_distinct(monkeypatch):
    upstream = SessionTransport(None)
    attempts = []

    async def dial(factory, host, port):
        attempts.append((host, port))
        if (host, port) == _PRIMARY[0]:
            raise OSError(errno.ECONNREFUSED, "dial refused")
        upstream.attach(factory())
        return upstream, upstream.side

    monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", dial)
    async with running_proxy() as server:
        client = SessionTransport(("127.0.0.1", 40100))
        client.attach(server._make_client())
        (session,) = server.get_sessions()
        await bounded(session.wait_closed())
        connect = server.get_stats()["connect"]
        assert attempts == list(_PRIMARY)
        assert [connect[key]["count"] for key in ("failed", "succeeded", "cancelled")] == [1, 1, 0]
        assert connect["setup_failed_after_connect"] == 1


async def test_stats_periodic_logging_disabled_by_default_and_stops(caplog):
    async with running_proxy() as server:
        assert server._stats_timer is None
    with pytest.raises(ValueError):
        ProxyServer(upstreams=_PRIMARY, stats_interval=0)

    async with running_proxy(stats_interval=0.01) as server:
        logged = asyncio.Event()
        log_stats = server._log_stats
        server._stats_timer.cancel()

        def observe():
            log_stats()
            logged.set()

        server._stats_timer = asyncio.get_running_loop().call_later(0.01, observe)
        await bounded(logged.wait())
        scheduled = server._stats_timer
        assert "Proxy statistics:" in caplog.text
        server.close()
        assert scheduled.cancelled() and server._stats_timer is None
