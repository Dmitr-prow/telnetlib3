"""CLI, statistics endpoint, and shutdown tests."""

# std imports
import os
import ast
import sys
import json
import errno
import signal
import socket
import asyncio
import logging
import subprocess

# 3rd party
import pytest

# local
import telnetlib3
from telnetlib3 import proxy_cli
from telnetlib3.proxy_server import ProxyServer

_UPSTREAM = ("127.0.0.1", 23)


async def bounded(awaitable):
    return await asyncio.wait_for(awaitable, 3)


async def read_stats(address):
    reader, writer = await bounded(asyncio.open_connection(*address))
    try:
        data = await bounded(reader.read())
        assert data.endswith(b"\n") and data.count(b"\n") == 1
        return json.loads(data.decode("utf-8"))
    finally:
        writer.close()
        await bounded(writer.wait_closed())


@pytest.mark.parametrize(
    "endpoint",
    [
        "telnet://host:23",
        "host:",
        ":23",
        "host:0",
        "host:65536",
        "::1:23",
        "[host]:23",
        "[::1]",
        "host:²",
    ],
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
    assert (
        proxy_cli.main(
            [
                "--upstream",
                "one:23",
                "--upstream",
                "[::1]:24",
                "--backup-upstream",
                "127.0.0.1:25",
                "--backup-upstream",
                "[::2]:26",
                "--load-balance",
                "round-robin",
                "--max-sessions",
                "4",
                "--connect-timeout",
                "3",
                "--close-timeout",
                "2",
                "--half-close-timeout",
                "5",
                "--stats-interval",
                "6",
                "--stats-port",
                "0",
                "--loglevel",
                "DEBUG",
                "--logfile",
                str(logfile),
            ]
        )
        == 0
    )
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
        capture_output=True,
        timeout=8,
        text=True,
    )
    assert result.returncode == 0
    for option in ("telnetlib3-proxy", "--upstream", "--stats-port", "--stats-interval"):
        assert option in result.stdout


def test_cli_logfile_failure_exits_one(tmp_path):
    assert (
        proxy_cli.main(
            ["--upstream", "127.0.0.1:23", "--logfile", str(tmp_path / "missing" / "proxy.log")]
        )
        == 1
    )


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


@pytest.mark.parametrize("stop_during_retry", [False, True])
async def test_stats_transient_accept_error_keeps_relay_running(monkeypatch, stop_during_retry):
    handlers = []

    async def echo(reader, writer):
        try:
            while data := await reader.read(1024):
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    def start_echo(reader, writer):
        handlers.append(asyncio.create_task(echo(reader, writer)))

    upstream = await asyncio.start_server(start_echo, "127.0.0.1", 0)
    server = ProxyServer(upstreams=(upstream.sockets[0].getsockname(),), port=0)
    stats = proxy_cli._StatsListener(server, "127.0.0.1", 0)
    loop = asyncio.get_running_loop()
    accept = loop.sock_accept
    ready = asyncio.Event()
    fail = asyncio.Event()
    failed = asyncio.Event()
    start = stats.start

    async def observe_start():
        await start()
        ready.set()

    async def fail_once(listener):
        if listener in stats._tasks and not failed.is_set():
            await fail.wait()
            failed.set()
            if os.name == "nt":
                raise OSError(0, "peer disappeared", None, 64)
            raise OSError(errno.ECONNABORTED, "peer disappeared")
        return await accept(listener)

    monkeypatch.setattr(stats, "start", observe_start)
    monkeypatch.setattr(loop, "sock_accept", fail_once)
    if stop_during_retry:
        monkeypatch.setattr(proxy_cli, "_ACCEPT_RETRY_DELAY", 60)

    task = asyncio.create_task(proxy_cli._run(server, stats))
    writer = None
    try:
        await bounded(ready.wait())
        listener = next(iter(stats._tasks))
        reader, writer = await bounded(asyncio.open_connection(*server.addresses[0]))
        writer.write(b"before")
        assert await bounded(reader.readexactly(6)) == b"before"
        fail.set()
        await bounded(failed.wait())
        assert server.is_serving() and not task.done()
        writer.write(b"after")
        assert await bounded(reader.readexactly(5)) == b"after"
        if stop_during_retry:
            assert listener not in stats._accepting
        else:
            snapshot = await read_stats(listener.getsockname())
            assert snapshot["sessions"]["active"] == 1
            assert snapshot["bytes"] == {"client_to_upstream": 11, "upstream_to_client": 11}
        signal.raise_signal(signal.SIGTERM)
        await bounded(task)
        assert await bounded(reader.read()) == b""
        assert listener.fileno() == -1 and all(worker.done() for worker in stats._tasks.values())
        assert not server.addresses and not server.get_sessions()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if writer is not None:
            writer.close()
            await bounded(writer.wait_closed())
        upstream.close()
        await bounded(upstream.wait_closed())
        await bounded(asyncio.gather(*handlers))


async def test_stats_fatal_accept_error_keeps_cli_failure_path(monkeypatch):
    server = ProxyServer(upstreams=(_UPSTREAM,), port=0)
    stats = proxy_cli._StatsListener(server, "127.0.0.1", 0)
    loop = asyncio.get_running_loop()
    accept = loop.sock_accept

    async def fail(listener):
        if listener in stats._tasks:
            raise OSError(errno.EBADF, "bad listener")
        return await accept(listener)

    monkeypatch.setattr(loop, "sock_accept", fail)
    with pytest.raises(OSError) as exc:
        await bounded(proxy_cli._run(server, stats))
    assert exc.value.errno == errno.EBADF
    assert not server.addresses
    assert all(sock.fileno() == -1 and worker.done() for sock, worker in stats._tasks.items())


def external_signals():
    if os.name == "nt":
        return [signal.CTRL_BREAK_EVENT]
    return [signal.SIGINT, signal.SIGTERM]


@pytest.mark.parametrize("signum", external_signals())
async def test_cli_end_to_end_and_external_shutdown(signum):
    creationflags = 0
    if os.name == "nt":
        import ctypes

        if not ctypes.windll.kernel32.GetConsoleProcessList((ctypes.c_ulong * 1)(), 1):
            pytest.skip("CTRL_BREAK_EVENT requires an attached Windows console")
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP

    async def upstream(label):
        async def shell(reader, writer):
            writer.write(label + "\r\n")
            await writer.drain()
            line = await reader.readline()
            if line:
                writer.write(line)
                await writer.drain()
            await reader.read()

        return await telnetlib3.create_server(
            host="127.0.0.1", port=0, shell=shell, connect_maxwait=0.25
        )

    listeners = []
    clients = []
    process = None
    try:
        for label in ("primary A", "primary B", "backup"):
            listeners.append(await bounded(upstream(label)))
        ports = [server.sockets[0].getsockname()[1] for server in listeners]
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "telnetlib3.proxy_cli",
            "--port",
            "0",
            "--stats-port",
            "0",
            "--connect-timeout",
            "0.5",
            "--load-balance",
            "round-robin",
            "--upstream",
            f"127.0.0.1:{ports[0]}",
            "--upstream",
            f"127.0.0.1:{ports[1]}",
            "--backup-upstream",
            f"127.0.0.1:{ports[2]}",
            stderr=asyncio.subprocess.PIPE,
            creationflags=creationflags,
        )
        addresses = {}
        while len(addresses) < 2:
            line = (await bounded(process.stderr.readline())).decode()
            assert line, f"CLI exited before readiness: {await process.wait()}"
            for kind in ("Statistics", "Telnet proxy"):
                marker = f"{kind} listening on "
                if marker in line:
                    addresses[kind] = ast.literal_eval(line.split(marker, 1)[1])[0]

        async def exchange(label):
            reader, writer = await bounded(telnetlib3.open_connection(*addresses["Telnet proxy"]))
            clients.append(writer)
            assert (await bounded(reader.readline())).strip() == label
            writer.write("hello\r\n")
            await writer.drain()
            assert (await bounded(reader.readline())).strip() == "hello"
            return reader, writer

        for label in ("primary A", "primary B"):
            _, writer = await exchange(label)
            writer.close()
            await bounded(writer.wait_closed())
        for primary in listeners[:2]:
            primary.close()
            await bounded(primary.wait_closed())
        active, _ = await exchange("backup")
        snapshot = await read_stats(addresses["Statistics"])
        assert snapshot["sessions"]["active"] == 1 and snapshot["sessions"]["completed"] == 2
        assert snapshot["connect"]["succeeded"]["count"] == 3
        assert snapshot["connect"]["failed"]["count"] == 2
        assert all(value > 0 for value in snapshot["bytes"].values())

        process.send_signal(signum)
        assert await bounded(active.read()) == ""
        assert await bounded(process.wait()) == 0, (await process.stderr.read()).decode()
        for address in addresses.values():
            with socket.socket() as replacement:
                if os.name == "posix":
                    replacement.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                replacement.bind(address)
                replacement.listen()
    finally:
        if process is not None and process.returncode is None:
            process.kill()
            await bounded(process.wait())
        for writer in clients:
            writer.close()
            await bounded(writer.wait_closed())
        for server in listeners:
            server.close()
            await bounded(server.wait_closed())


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
