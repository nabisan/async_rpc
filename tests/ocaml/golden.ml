open Core
module P = Async_rpc_kernel.Async_rpc_kernel_private.Protocol

let hex s = String.concat_map s ~f:(fun c -> sprintf "%02x" (Char.to_int c))
let bytes name s = printf "bytes %s %s\n" name (hex s)
let digest name d = printf "digest %s %s\n" name d
let enc w v = Bin_prot.Writer.to_string w v
let id n = P.Query_id.t_of_sexp (Sexp.Atom (Int.to_string n))
let tag = P.Rpc_tag.of_string
let len s = Bin_prot.Nat0.of_int (String.length s)
let msg m payload = enc P.Message.bin_writer_nat0_t m ^ payload

let query ?metadata name version n payload =
  msg (Query { tag = tag name; version; id = id n; metadata; data = len payload }) payload
;;

let response n payload = msg (Response { id = id n; data = Ok (len payload) }) payload

let error n e =
  enc P.Message.bin_writer_nat0_t (Response { id = id n; data = Error e })
;;

let initial wi we r =
  enc
    (P.Stream_initial_message.bin_writer_t wi we)
    { unused_query_id = P.Unused_query_id.t; initial = r }
;;

let hello = enc String.bin_writer_t "hello"

let () =
  bytes "header_v1" (enc P.Header.bin_writer_t (P.Header.create_exn () ~protocol:Rpc ~supported_versions:[ 1 ]));
  bytes "header_v2" (enc P.Header.bin_writer_t (P.Header.create_exn () ~protocol:Rpc ~supported_versions:[ 1; 2 ]));
  bytes "heartbeat" (enc P.Message.bin_writer_nat0_t Heartbeat);
  bytes "query" (query "ping" 3 7 hello);
  bytes "query_metadata" (query ~metadata:"m" "ping" 3 7 hello);
  bytes
    "query_v1"
    (msg (Query_v1 { tag = tag "ping"; version = 3; id = id 7; data = len hello }) hello);
  bytes "response_ok" (response 7 hello);
  bytes
    "error_bin_io_exn"
    (error 7 (Bin_io_exn (Sexp.List [ Atom "location"; List [ Atom "a b"; Atom "" ] ])));
  bytes "error_connection_closed" (error 7 Connection_closed);
  bytes "error_write_error" (error 7 (Write_error (Atom "w")));
  bytes "error_uncaught_exn" (error 7 (Uncaught_exn (List [ Atom "x"; List [] ])));
  bytes "error_unimplemented_rpc" (error 7 (Unimplemented_rpc (tag "ping", `Version 3)));
  bytes "error_unknown_query_id" (error 7 (Unknown_query_id (id 9)));
  let five = enc Int.bin_writer_t 5 in
  bytes
    "stream_query"
    (query "ticks" 1 8 (enc P.Stream_query.bin_writer_nat0_t (`Query (len five)) ^ five));
  bytes "stream_abort" (query "ticks" 1 8 (enc P.Stream_query.bin_writer_nat0_t `Abort));
  bytes "stream_initial_ok" (response 8 (initial Unit.bin_writer_t String.bin_writer_t (Ok ())));
  bytes
    "stream_initial_error"
    (response 8 (initial Unit.bin_writer_t String.bin_writer_t (Error "denied")));
  bytes "state_initial" (response 8 (initial Int.bin_writer_t String.bin_writer_t (Ok 100)));
  bytes
    "stream_update"
    (response 8 (enc P.Stream_response_data.bin_writer_nat0_t (`Ok (len five)) ^ five));
  bytes "stream_eof" (response 8 (enc P.Stream_response_data.bin_writer_nat0_t `Eof));
  digest "query_id" [%bin_digest: P.Query_id.t];
  digest "sexp" [%bin_digest: Sexp.t];
  digest "rpc_error" [%bin_digest: P.Rpc_error.t];
  digest "header" [%bin_digest: P.Header.t];
  digest "rpc_result" [%bin_digest: unit P.Rpc_result.t];
  digest "query_v1" [%bin_digest: unit P.Query_v1.needs_length];
  digest "query_v2" [%bin_digest: unit P.Query.needs_length];
  digest "response" [%bin_digest: unit P.Response.needs_length];
  digest "message" [%bin_digest: unit P.Message.needs_length];
  digest "stream_query" [%bin_digest: unit P.Stream_query.needs_length];
  digest "stream_initial" [%bin_digest: (unit, unit) P.Stream_initial_message.t];
  digest "stream_data" [%bin_digest: unit P.Stream_response_data.needs_length]
;;
