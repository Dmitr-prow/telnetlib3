proxy_server
------------

.. automodule:: telnetlib3.proxy_server

The following complete example starts a local byte-echo upstream and relays
one message through a proxy on an ephemeral port:

.. code-block:: python

   import asyncio

   from telnetlib3.proxy_server import ProxyServer


   async def echo(reader, writer):
       try:
           writer.write(await reader.readexactly(5))
           await writer.drain()
       finally:
           writer.close()
           await writer.wait_closed()


   async def main():
       upstream = await asyncio.start_server(echo, "127.0.0.1", 0)
       async with upstream:
           proxy = ProxyServer(upstreams=[upstream.sockets[0].getsockname()], port=0)
           await proxy.start()
           try:
               reader, writer = await asyncio.open_connection(*proxy.addresses[0])
               try:
                   writer.write(b"hello")
                   await writer.drain()
                   print(await reader.readexactly(5))
                   print(proxy.get_stats()["bytes"])
               finally:
                   writer.close()
                   await writer.wait_closed()
           finally:
               proxy.close()
               await proxy.wait_closed()


   asyncio.run(main())

After startup, call public methods in the owning event loop. From another
thread, submit work through ``loop.call_soon_threadsafe()`` or
``asyncio.run_coroutine_threadsafe()``. A server instance cannot be restarted.
After a shutdown timeout, the server can still be closing; the timeout does
not confirm that its resources have been released.

:meth:`~telnetlib3.proxy_server.ProxyServer.get_stats` returns a detached
JSON-compatible snapshot:

* ``bytes``: ``client_to_upstream`` and ``upstream_to_client`` totals.
* ``sessions``: ``active``, ``completed``, ``completed_lifetime_seconds_total``
  and ``live`` (ID, lifetime so far, and bytes of each unfinished session).
* ``connect``: ``succeeded``, ``failed``, and ``cancelled`` each have ``count``
  and ``latency_seconds_total``. ``setup_failed_after_connect`` counts failures
  during setup after TCP success separately.
* ``rejected``: ``limit`` and ``not_serving`` counts.

Completed sessions contribute to aggregates without keeping their individual
records. The optional ``stats_interval`` controls INFO logging of the same
snapshot; it does not open a statistics port. For CLI and wire protocol
details see :ref:`telnet-proxy`.

.. autoclass:: telnetlib3.proxy_server.ProxyServer
   :members:
