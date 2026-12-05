# Direct stream writer

- STATUS: OPEN
- PRIORITY: 60

Pipe_rpc.implement_direct: write updates straight into the transport
without the intermediate pipe, with groups for fan-out of one serialized
update to many subscribers. Market data needs this.
