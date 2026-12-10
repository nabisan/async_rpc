## Unreleased

## Release v0.3.1

- Depend on async_unix v0.3.1, which bounds an idle wait by the time left to
  the nearest alarm.

## Release v0.3.0

- `async_rpc::Sexp` re-exports `sexp::Sexp`. Atoms are bytes, so non-UTF-8
  atoms from a peer decode.
- `RpcError` displays its sexp in human layout; `Debug` prints machine layout.

## Release v0.2.1

- Pin `persistent_connection` to tag v0.1.0. v0.2.0 was tagged with a path
  dependency and does not build outside this workspace.

## Release v0.2.0

- `persistent::tcp`: reconnecting RPC client over TCP. Connects within the
  handshake timeout, then runs `Connection::client`.
- `Connection` implements `persistent_connection::Closable`. `ConnectError`
  implements `PartialEq` so repeated errors are deduplicated.
- Depend on async_unix v0.2.0.

## Release v0.1.0

- Initial release: Async_rpc protocol v1 and v2, byte-compatible with
  async_rpc_kernel v0.16. `Rpc`, `OneWay`, `PipeRpc` and `StateRpc` over TCP
  or in-process pipes.
