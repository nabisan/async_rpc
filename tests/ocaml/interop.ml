open Core
open Async

let ping = Rpc.Rpc.create ~name:"ping" ~version:1 ~bin_query:Int.bin_t ~bin_response:Int.bin_t
let echo = Rpc.Rpc.create ~name:"echo" ~version:1 ~bin_query:String.bin_t ~bin_response:String.bin_t
let nope = Rpc.Rpc.create ~name:"nope" ~version:1 ~bin_query:Int.bin_t ~bin_response:Int.bin_t

let ticks =
  Rpc.Pipe_rpc.create
    ~name:"ticks"
    ~version:1
    ~bin_query:Int.bin_t
    ~bin_response:Int.bin_t
    ~bin_error:String.bin_t
    ()
;;

let book =
  Rpc.State_rpc.create
    ~name:"book"
    ~version:1
    ~bin_query:String.bin_t
    ~bin_state:Int.bin_t
    ~bin_update:Int.bin_t
    ~bin_error:String.bin_t
    ()
;;

let log = Rpc.One_way.create ~name:"log" ~version:1 ~bin_msg:String.bin_t

let implementations =
  Rpc.Implementations.create_exn
    ~on_unknown_rpc:`Continue
    ~implementations:
      [ Rpc.Rpc.implement' ping (fun () x -> x + 1)
      ; Rpc.Rpc.implement echo (fun () s -> return s)
      ; Rpc.Pipe_rpc.implement ticks (fun () n ->
          if n < 0
          then return (Error (sprintf "%d ticks" n))
          else (
            let r, w = Pipe.create () in
            let rec loop i =
              if i = n || Pipe.is_closed w
              then (
                Pipe.close w;
                return ())
              else (
                Pipe.write_without_pushback w i;
                let%bind () = after (Time_float.Span.of_ms 10.) in
                loop (i + 1))
            in
            don't_wait_for (loop 0);
            return (Ok r)))
      ; Rpc.State_rpc.implement book (fun () sym ->
          if String.equal sym "AAPL"
          then return (Ok (100, Pipe.of_list [ -1; 1 ]))
          else return (Error ("no book for " ^ sym)))
      ; Rpc.One_way.implement log (fun () m -> eprintf "server log: %s\n" m)
      ]
;;

let server port =
  let%bind (_ : (Socket.Address.Inet.t, int) Tcp.Server.t) =
    Rpc.Connection.serve
      ~implementations
      ~initial_connection_state:(fun _ conn ->
        upon (Rpc.Connection.close_reason conn ~on_close:`finished) (fun reason ->
          eprintf "server closed: %s\n" (Info.to_string_hum reason);
          shutdown 0))
      ~where_to_listen:(Tcp.Where_to_listen.of_port port)
      ()
  in
  printf "listening\n";
  Deferred.never ()
;;

let reason = function
  | Rpc.Pipe_close_reason.Closed_remotely -> "closed remotely"
  | Closed_locally -> "closed locally"
  | Error _ -> "error"
;;

let client port =
  let%bind conn =
    Rpc.Connection.client
      (Tcp.Where_to_connect.of_host_and_port { host = "127.0.0.1"; port })
    >>| Result.ok_exn
  in
  let%bind r = Rpc.Rpc.dispatch_exn ping conn 41 in
  printf "ping %d\n" r;
  let%bind r = Rpc.Rpc.dispatch_exn echo conn "hi" in
  printf "echo %s\n" r;
  let%bind r = Rpc.Rpc.dispatch nope conn 1 in
  (match r with
   | Error e when String.is_substring (Error.to_string_hum e) ~substring:"Unimplemented_rpc"
     -> printf "nope unimplemented nope 1\n"
   | _ -> failwith "nope");
  Rpc.One_way.dispatch_exn log conn "filled 100";
  printf "log sent\n";
  let%bind pipe, md = Rpc.Pipe_rpc.dispatch_exn ticks conn 3 in
  let%bind () = Pipe.iter_without_pushback pipe ~f:(printf "tick %d\n") in
  let%bind why = Rpc.Pipe_rpc.close_reason md in
  printf "ticks %s\n" (reason why);
  let%bind r = Rpc.Pipe_rpc.dispatch ticks conn (-1) in
  (match Or_error.ok_exn r with
   | Error why -> printf "ticks refused %s\n" why
   | Ok _ -> failwith "ticks -1 accepted");
  let%bind pipe, md = Rpc.Pipe_rpc.dispatch_exn ticks conn 1000 in
  let%bind () =
    Deferred.repeat_until_finished 2 (fun k ->
      match%map Pipe.read pipe with
      | `Ok t ->
        printf "tick Some(%d)\n" t;
        if k = 1 then `Finished () else `Repeat (k - 1)
      | `Eof -> failwith "early eof")
  in
  Pipe.close_read pipe;
  let%bind r = Rpc.Rpc.dispatch_exn ping conn 1 in
  printf "ping %d\n" r;
  let%bind why = Rpc.Pipe_rpc.close_reason md in
  printf "ticks %s\n" (reason why);
  let%bind state, pipe, md =
    match%map Rpc.State_rpc.dispatch book conn "AAPL" >>| Or_error.ok_exn with
    | Ok x -> x
    | Error why -> failwith why
  in
  printf "book %d\n" state;
  let%bind () = Pipe.iter_without_pushback pipe ~f:(printf "delta %d\n") in
  let%bind why = Rpc.State_rpc.close_reason md in
  printf "book %s\n" (reason why);
  let%bind r = Rpc.State_rpc.dispatch book conn "MSFT" in
  (match Or_error.ok_exn r with
   | Error why -> printf "book refused %s\n" why
   | Ok _ -> failwith "MSFT accepted");
  let%bind () = Rpc.Connection.close conn in
  printf "closed\n";
  return ()
;;

let () =
  Command.async
    ~summary:"async_rpc interop peer"
    (let%map_open.Command mode = anon ("MODE" %: string)
     and port = anon ("PORT" %: int) in
     fun () ->
       match mode with
       | "server" -> server port
       | "client" -> client port
       | _ -> failwith "MODE is server or client")
  |> Command_unix.run
;;
