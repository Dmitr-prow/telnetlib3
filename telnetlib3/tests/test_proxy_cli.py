"""CLI, statistics endpoint, and shutdown tests."""

import asyncio
import json
import logging
import os
import signal
import socket
import subprocess
import sys

import pytest

from telnetlib3 import proxy_cli
from telnetlib3.proxy_server import ProxyServer


_UPSTREAM = ("127.0.0.1", 23)


async def bounded(awaitable):
    return await asyncio.wait_for(awaitable, 3)


@pytest.mark.parametrize(
    "endpoint",
    ["telnet://host:23", "host:", ":23", "host:0", "host:65536", "::1:23", "[host]:23",
     "[::1]", "host:²"],
)
def test_invalid_cli_upstream_exits_two(endpoint):
    with pytest.raises(SystemExit) as exc:
        proxy_cli.main(["--upstream", endpoint])
    assert exc.value.code == 2


@pytest.mark.parametrize(
    "options",
    [
        ["--stats-port", "-1"],
        ["--stats-interval", "0"],
        ["--connect-timeout", "nan"],
        ["--max-sessions", "0"],
        ["--load-balance", "least-loaded"],
        ["--loglevel", "quiet"],
        ["--host", "telnet://host"],
        ["--stats-host", "[::1]", "--stats-port", "0"],
    ],
)
def test_invalid_cli_configuration_exits_two(options):
    with pytest.raises(SystemExit) as exc:
        proxy_cli.main(["--upstream", "localhost:23", *options])
    assert exc.value.code == 2


def test_cli_repeatable_addresses_and_explicit_stats(monkeypatch, tmp_path):
    logfile = tmp_path / "proxy.log"
    logfile.write_text("before\n", encoding="utf-8")
    root = logging.getLogger()
    initial = (root.level, root.handlers[:])

    async def run(server, stats):
        assert server._upstreams == (("one", 23), ("::1", 24))
        assert server._backups == (("127.0.0.1", 25), ("::2", 26))
        assert server._load_balance == "round_robin" and server._max_sessions == 4
        assert server._connect_timeout == 3 and server._close_timeout == 2
        assert server._half_close_timeout == 5 and server._stats_interval == 6
        assert (stats._host, stats._port) == ("127.0.0.1", 0)
        proxy_cli.logger.debug("configured")

    monkeypatch.setattr(proxy_cli, "_run", run)
    assert proxy_cli.main([
        "--upstream", "one:23", "--upstream", "[::1]:24",
        "--backup-upstream", "127.0.0.1:25", "--backup-upstream", "[::2]:26",
        "--load-balance", "round-robin", "--max-sessions", "4", "--connect-timeout", "3",
        "--close-timeout", "2", "--half-close-timeout", "5", "--stats-interval", "6",
        "--stats-port", "0", "--loglevel", "DEBUG", "--logfile", str(logfile),
    ]) == 0
    records = logfile.read_text(encoding="utf-8")
    assert records.startswith("before\n") and records.count("configured") == 1
    assert (root.level, root.handlers) == initial


def test_cli_does_not_open_stats_without_port(monkeypatch):
    async def run(server, stats):
        assert stats is None and server._stats_interval is None

    monkeypatch.setattr(proxy_cli, "_run", run)
    assert proxy_cli.main(["--upstream", "127.0.0.1:23"]) == 0


def test_cli_module_help():
    result = subprocess.run(
        [sys.executable, "-B", "-m", "telnetlib3.proxy_cli", "--help"],
        capture_output=True, timeout=8, text=True,
    )
    assert result.returncode == 0
    for option in ("telnetlib3-proxy", "--upstream", "--stats-port", "--stats-interval"):
        assert option in result.stdout


def test_cli_logfile_failure_exits_one(tmp_path):
    assert proxy_cli.main([
        "--upstream", "127.0.0.1:23", "--logfile", str(tmp_path / "missing" / "proxy.log")
    ]) == 1


async def test_stats_wire_snapshot_ends_with_newline_and_eof():
    server = ProxyServer(upstreams=(_UPSTREAM,))
    stats = proxy_cli._StatsListener(server, "127.0.0.1", 0)
    await stats.start()
    try:
        listener = next(iter(stats._tasks))
        reader, writer = await bounded(asyncio.open_connection(*listener.getsockname()))
        try:
            data = await bounded(reader.read())
            assert data.endswith(b"\n") and data.count(b"\n") == 1
            assert json.loads(data.decode("utf-8")) == server.get_stats()
            assert await reader.read() == b""
        finally:
            writer.close()
            await bounded(writer.wait_closed())
    finally:
        stats.close()
        await stats.wait_closed(2.0)
        assert listener.fileno() == -1


async def test_stats_write_timeout_limits_clients_and_shutdown(monkeypatch):
    server = ProxyServer(upstreams=(_UPSTREAM,))
    stats = proxy_cli._StatsListener(server, "127.0.0.1", 0)
    loop = asyncio.get_running_loop()
    writes = asyncio.Queue()
    stopped = asyncio.Queue()

    async def block(peer, data):
        writes.put_nowait(peer)
        try:
            await loop.create_future()
        finally:
            stopped.put_nowait(peer)

    monkeypatch.setattr(loop, "sock_sendall", block)
    await stats.start()
    try:
        listener = next(iter(stats._tasks))
        with socket.socket() as first, socket.socket() as second:
            first.setblocking(False)
            second.setblocking(False)
            await bounded(loop.sock_connect(first, listener.getsockname()))
            accepted_first = await bounded(writes.get())
            await bounded(loop.sock_connect(second, listener.getsockname()))
            assert writes.empty()
            assert await bounded(stopped.get()) is accepted_first
            accepted_second = await bounded(writes.get())
            assert accepted_first.fileno() == -1
            stats.close()
            await stats.wait_closed(2.0)
            assert await bounded(stopped.get()) is accepted_second
            assert accepted_second.fileno() == -1
    finally:
        stats.close()
        await stats.wait_closed(2.0)


async def test_stats_bind_error_closes_proxy_listener():
    with socket.socket() as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        server = ProxyServer(upstreams=(_UPSTREAM,), port=0)
        stats = proxy_cli._StatsListener(server, *occupied.getsockname())
        with pytest.raises(OSError):
            await bounded(proxy_cli._run(server, stats))
        await server.wait_closed()
        assert not server.addresses and not server._accept_tasks


@pytest.mark.parametrize("during_start", [False, True])
@pytest.mark.parametrize(
    "signum", [signal.SIGINT, signal.SIGTERM] + ([signal.SIGBREAK] if os.name == "nt" else [])
)
async def test_cli_signal_requests_shutdown_and_restores_handler(monkeypatch, during_start, signum):
    server = ProxyServer(upstreams=(_UPSTREAM,), port=0)
    stats = proxy_cli._StatsListener(server, "127.0.0.1", 0)
    ready = asyncio.Event()
    previous = signal.getsignal(signum)

    if during_start:
        async def hold_bind():
            ready.set()
            await asyncio.get_running_loop().create_future()

        monkeypatch.setattr(server, "_bind_listeners", hold_bind)
    else:
        start = stats.start

        async def observe_start():
            await start()
            ready.set()

        monkeypatch.setattr(stats, "start", observe_start)

    task = asyncio.create_task(proxy_cli._run(server, stats))
    try:
        await bounded(ready.wait())
        assert signal.getsignal(signum) != previous
        signal.raise_signal(signum)
        await bounded(task)
        await server.wait_closed()
        assert signal.getsignal(signum) == previous
        assert not server.addresses and not server._accept_tasks
        assert all(sock.fileno() == -1 and worker.done() for sock, worker in stats._tasks.items())
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
