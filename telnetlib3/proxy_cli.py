"""Command-line entry point for the Telnet relay."""

# std imports
import os
import sys
import json
import errno
import signal
import socket
import asyncio
import logging
import argparse
import ipaddress
from typing import Set, Dict, Iterator, Optional, Sequence
from contextlib import contextmanager

# local
from .proxy import Upstream
from .accessories import TRACE, _DEFAULT_LOGFMT
from .proxy_server import ProxyServer, _validate_port, _stop_tcp_accept, _bind_tcp_listeners

logger = logging.getLogger(__name__)
_ACCEPT_RETRY_DELAY = 0.05
_ACCEPT_RETRY_ERRNOS = {errno.ECONNABORTED, errno.ECONNRESET}
# ERROR_NETNAME_DELETED, ERROR_CONNECTION_ABORTED, WSAECONNABORTED, WSAECONNRESET.
_ACCEPT_RETRY_WINERRORS = {64, 1236, 10053, 10054}
_LEVELS = {
    "trace": TRACE,
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warning": logging.WARNING,
    "warn": logging.WARNING,
    "error": logging.ERROR,
    "critical": logging.CRITICAL,
    "fatal": logging.CRITICAL,
}
_SERVER_OPTIONS = (
    "host",
    "port",
    "load_balance",
    "max_sessions",
    "connect_timeout",
    "close_timeout",
    "half_close_timeout",
    "stats_interval",
)


def _upstream(value: str) -> Upstream:
    try:
        if value.startswith("["):
            host, separator, port = value[1:].partition("]:")
            ipaddress.IPv6Address(host)
        else:
            host, separator, port = value.partition(":")
            if not host or any(char.isspace() or char in "/\\[]@?#" for char in host):
                raise ValueError
        if not separator or not port.isascii() or not port.isdecimal():
            raise ValueError
        number = int(port)
        _validate_port(number, 1)
    except ValueError:
        raise argparse.ArgumentTypeError("expected HOST:PORT or [IPv6]:PORT") from None
    return host, number


def _listen_host(value: str) -> str:
    if not value or any(char.isspace() or char in "/\\[]@?#" for char in value):
        raise argparse.ArgumentTypeError("expected a hostname or an unbracketed IP address")
    if ":" in value:
        try:
            ipaddress.IPv6Address(value)
        except ValueError:
            raise argparse.ArgumentTypeError("expected an unbracketed IPv6 address") from None
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="telnetlib3-proxy",
        description="Relay Telnet sessions to one or more upstreams.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        argument_default=argparse.SUPPRESS,
    )
    parser.add_argument("--host", type=_listen_host, help="Telnet listener address")
    parser.add_argument("--port", type=int, help="Telnet listener port")
    parser.add_argument(
        "--upstream", action="append", type=_upstream, required=True, help="Primary upstream"
    )
    parser.add_argument(
        "--backup-upstream", action="append", type=_upstream, default=[], help="Backup upstreams"
    )
    parser.add_argument(
        "--load-balance", choices=("round-robin", "random"), help="Primary ordering"
    )
    parser.add_argument("--max-sessions", type=int, help="Maximum concurrent Telnet sessions")
    parser.add_argument("--connect-timeout", type=float, help="Upstream attempt timeout in seconds")
    parser.add_argument("--close-timeout", type=float, help="Shutdown timeout in seconds")
    parser.add_argument("--half-close-timeout", type=float, help="Half-close timeout in seconds")
    parser.add_argument("--loglevel", default="info", type=str.lower, choices=_LEVELS)
    parser.add_argument("--logfile", help="Append log records to this file (otherwise stderr)")
    parser.add_argument(
        "--stats-host",
        default="127.0.0.1",
        type=_listen_host,
        help="Statistics address; a non-loopback bind exposes unauthenticated statistics",
    )
    parser.add_argument(
        "--stats-port", type=int, help="Enable the statistics listener on this port"
    )
    parser.add_argument(
        "--stats-interval",
        type=float,
        help="Log statistics periodically in seconds (off if omitted)",
    )
    return parser


@contextmanager
def _logging(level: int, filename: Optional[str]) -> Iterator[None]:
    handler = (
        logging.FileHandler(filename, mode="a", encoding="utf-8")
        if filename is not None
        else logging.StreamHandler()
    )
    handler.setFormatter(logging.Formatter(_DEFAULT_LOGFMT))
    saved = []
    try:
        for name in (__name__, "telnetlib3.proxy_server", "telnetlib3.proxy"):
            target = logging.getLogger(name)
            saved.append((target, target.level, target.propagate, target.handlers[:]))
            target.handlers = [handler]
            target.setLevel(level)
            target.propagate = False
        yield
    finally:
        for target, old_level, propagate, handlers in saved:
            target.handlers = handlers
            target.setLevel(old_level)
            target.propagate = propagate
        handler.close()


@contextmanager
def _shutdown_signals(stop: asyncio.Event) -> Iterator[None]:
    loop = asyncio.get_running_loop()
    signals = [signal.SIGINT, signal.SIGTERM]
    sigbreak = getattr(signal, "SIGBREAK", None)
    if os.name == "nt" and sigbreak is not None:
        signals.append(sigbreak)
    previous = {}
    try:
        for signum in signals:
            old = signal.getsignal(signum)
            if os.name == "nt":
                signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
            else:
                loop.add_signal_handler(signum, stop.set)
            previous[signum] = old
        yield
    finally:
        for signum, old in previous.items():
            if os.name != "nt":
                loop.remove_signal_handler(signum)
            signal.signal(signum, old)


class _StatsListener:
    """Send one snapshot per peer, with one active write per listening socket."""

    def __init__(self, server: ProxyServer, host: str, port: int) -> None:
        self._server, self._host, self._port = server, host, port
        self._tasks: Dict[socket.socket, asyncio.Task[None]] = {}
        self._accepting: Set[socket.socket] = set()
        self._closing = False

    async def start(self) -> None:
        """Bind the statistics sockets and start their accept tasks."""
        listeners = await _bind_tcp_listeners(self._host, self._port, 8)
        loop = asyncio.get_running_loop()
        try:
            if not self._closing:
                for listener in listeners:
                    self._tasks[listener] = loop.create_task(self._serve(listener))
        finally:
            for listener in listeners:
                if listener not in self._tasks:
                    listener.close()
        if self._tasks:
            logger.info(
                "Statistics listening on %s", tuple(sock.getsockname() for sock in self._tasks)
            )

    async def _serve(self, listener: socket.socket) -> None:
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        while not self._closing:
            try:
                self._accepting.add(listener)
                try:
                    peer, _ = await loop.sock_accept(listener)
                finally:
                    self._accepting.discard(listener)
            except OSError as exc:
                winerror = getattr(exc, "winerror", None)
                if winerror is not None:
                    retry = winerror in _ACCEPT_RETRY_WINERRORS
                else:
                    retry = exc.errno in _ACCEPT_RETRY_ERRNOS
                if not retry:
                    raise
                # Retry aborted connections without spinning on a burst of errors.
                await asyncio.sleep(_ACCEPT_RETRY_DELAY)
                continue
            with peer:
                if self._closing:
                    return
                snapshot = json.dumps(
                    self._server.get_stats(), allow_nan=False, separators=(",", ":")
                )
                try:
                    await asyncio.wait_for(
                        loop.sock_sendall(peer, snapshot.encode("utf-8") + b"\n"), 1.0
                    )
                except (OSError, asyncio.TimeoutError):
                    pass

    def close(self) -> None:
        """Stop accepting and cancel pending statistics writes or retry delays."""
        if self._closing:
            return
        self._closing = True
        for listener, task in self._tasks.items():
            if listener not in self._accepting:
                task.cancel()
            _stop_tcp_accept(listener, task, self._accepting)

    async def wait_closed(self, timeout: float) -> None:
        """Wait for the accept tasks to exit within the shutdown budget."""
        if self._tasks:
            done, pending = await asyncio.wait(self._tasks.values(), timeout=timeout)
            if pending:
                raise asyncio.TimeoutError("Statistics listener shutdown was not confirmed")
            for task in done:
                if not task.cancelled():
                    task.result()


async def _run(server: ProxyServer, stats: Optional[_StatsListener]) -> None:
    stop = asyncio.Event()

    async def start() -> None:
        await server.start()
        if stats is not None:
            await stats.start()
        logger.info("Telnet proxy listening on %s", server.addresses)

    with _shutdown_signals(stop):
        joining = asyncio.create_task(start())
        stopping = asyncio.create_task(stop.wait())
        closed = None
        try:
            done, _ = await asyncio.wait((joining, stopping), return_when=asyncio.FIRST_COMPLETED)
            if joining in done:
                await joining
            if not stop.is_set():
                closed = asyncio.create_task(server.wait_closed())
                tasks = [closed, stopping]
                if stats is not None:
                    tasks.extend(stats._tasks.values())
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                if not stop.is_set():
                    for task in done:
                        task.result()
                    raise RuntimeError("Proxy listener stopped unexpectedly")
        finally:
            joining.cancel()
            stopping.cancel()
            if closed is not None:
                closed.cancel()
            if stats is not None:
                stats.close()
            server.close()
            await asyncio.gather(joining, stopping, return_exceptions=True)
            if closed is not None:
                await asyncio.gather(closed, return_exceptions=True)
            shutdown = [server.wait_closed()]
            if stats is not None:
                shutdown.append(stats.wait_closed(server._close_timeout + 1.0))
            for result in await asyncio.gather(*shutdown, return_exceptions=True):
                if isinstance(result, BaseException):
                    raise result


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run the proxy from command-line arguments and return an exit status."""
    parser = _parser()
    args = parser.parse_args(argv)
    options = {name: getattr(args, name) for name in _SERVER_OPTIONS if hasattr(args, name)}
    if options.get("load_balance") == "round-robin":
        options["load_balance"] = "round_robin"
    try:
        server = ProxyServer(
            upstreams=args.upstream, backup_upstreams=args.backup_upstream, **options
        )
        stats_port = getattr(args, "stats_port", None)
        stats = None
        if stats_port is not None:
            _validate_port(stats_port, 0)
            stats = _StatsListener(server, args.stats_host, stats_port)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        with _logging(_LEVELS[args.loglevel], getattr(args, "logfile", None)):
            try:
                asyncio.run(_run(server, stats))
            except (OSError, asyncio.TimeoutError, RuntimeError) as exc:
                logger.error("%s", exc)
                return 1
    except OSError as exc:
        print(f"telnetlib3-proxy: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
