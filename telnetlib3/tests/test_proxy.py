"""Tests for the internal byte-transparent relay protocol."""

import os
import sys
import asyncio
import logging
import socket
import struct
import zlib
from contextlib import asynccontextmanager

import pytest

from telnetlib3 import proxy, stream_writer
from telnetlib3.accessories import TRACE
from telnetlib3.proxy import _RelayEvent, _RelayProtocol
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
        *, address=("127.0.0.1", 41000), client=None, upstream=("upstream.invalid", 23), **options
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
            session_id="session-1", client=client.side, upstream=upstream, **options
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
                    session_id="real", client=client, upstream=(host, target[1])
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

        async def run():
            executed.append((field, getattr(session, field) is asyncio.current_task()))
            await original()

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
                    session_id="relay", client=side, upstream=upstream_listener.getsockname()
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
async def test_real_backpressure_keeps_same_drain_blocked_during_reverse_io(
    direction, monkeypatch
):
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
