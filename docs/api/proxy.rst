proxy
-----

.. automodule:: telnetlib3.proxy

A :class:`~telnetlib3.proxy.TelnetProxy` represents one admitted session.
Use :meth:`telnetlib3.proxy_server.ProxyServer.get_sessions` to inspect its
ID and peer addresses. Call :meth:`telnetlib3.proxy.TelnetProxy.close` and
await :meth:`telnetlib3.proxy.TelnetProxy.wait_closed` in the server's event
loop to close it and confirm cleanup. See
:class:`telnetlib3.proxy_server.ProxyServer` for server setup and shutdown.

.. autoclass:: telnetlib3.proxy.TelnetProxy
   :members:
