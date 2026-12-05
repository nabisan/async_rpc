# Persistent connection over TCP

- STATUS: CLOSED
- PRIORITY: 80
- TAGS: release

0.2.0. persistent::tcp (Persistent_connection.Rpc.create'): connect with the
handshake timeout, then Connection::client. Closable for Connection,
ConnectError with PartialEq for dedup. async_unix v0.2.0.
