# Flush pipe responses on close

- STATUS: OPEN
- PRIORITY: 40

OCaml close waits up to 5 s for open Pipe_rpc responses to drain
(Instance.flush) before closing the writer. Here close aborts them at once
and flushes only what the writer already holds.
