# Move Sexp to the sexp crate

- STATUS: CLOSED
- PRIORITY: 40
- TAGS: release

Sexp lives here for Rpc_error. When the sexp library exists, depend on it
and keep the bin_io/bin_shape impls there.

0.3.0: depends on sexp v0.1.0; src/sexp.rs removed, async_rpc::Sexp
re-exports sexp::Sexp. Atoms are bytes, so non-UTF-8 atoms from a peer now
decode. RpcError Display prints the sexp in hum layout; Debug prints mach.
Shape digest unchanged; make check and make interop pass.
