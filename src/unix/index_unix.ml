(* The MIT License

   Copyright (c) 2019 Craig Ferguson <craig@tarides.com>
                      Thomas Gazagnaire <thomas@tarides.com>
                      Ioana Cristescu <ioana@tarides.com>
                      Clément Pascutto <clement@tarides.com>

   Permission is hereby granted, free of charge, to any person obtaining a copy
   of this software and associated documentation files (the "Software"), to deal
   in the Software without restriction, including without limitation the rights
   to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
   copies of the Software, and to permit persons to whom the Software is
   furnished to do so, subject to the following conditions:

   The above copyright notice and this permission notice shall be included in
   all copies or substantial portions of the Software. *)

open! Import

let src = Logs.Src.create "index_unix" ~doc:"Index_unix"

module Log = (val Logs.src_log src : Logs.LOG)

exception RO_not_allowed

let current_version = "00000001"

module Stats = Index.Stats

module IO : Index.Platform.IO = struct
  let ( ++ ) = Int63.add
  let ( -- ) = Int63.sub

  type t = {
    mutable file : string;
    mutable header : int63;
    mutable raw : Raw.t;
    mutable offset : int63;
    mutable flushed : int63;
    mutable fan_size : int63;
    readonly : bool;
    log_entry_size : int option;
        (** The size of the entries, if the file is a log. See [check_size]. *)
    buf : Buffer.t;
    flush_callback : unit -> unit;
  }

  let flush ?no_callback ?(with_fsync = false) t =
    if t.readonly then raise RO_not_allowed;
    if not (Buffer.is_empty t.buf) then (
      let buf_len = Buffer.length t.buf in
      let offset = t.offset in
      (match no_callback with Some () -> () | None -> t.flush_callback ());
      Log.debug (fun l -> l "[%s] flushing %d bytes" t.file buf_len);
      Buffer.write_with (Raw.unsafe_write t.raw ~off:t.flushed) t.buf;
      Buffer.clear t.buf;
      Raw.Offset.set t.raw offset;
      assert (t.flushed ++ Int63.of_int buf_len = t.header ++ offset);
      t.flushed <- offset ++ t.header);
    if with_fsync then Raw.fsync t.raw

  let rename ~src ~dst =
    flush ~with_fsync:true src;
    Raw.close dst.raw;
    Unix.rename src.file dst.file;
    Buffer.clear dst.buf;
    src.file <- dst.file;
    dst.header <- src.header;
    dst.fan_size <- src.fan_size;
    dst.offset <- src.offset;
    dst.flushed <- src.flushed;
    dst.raw <- src.raw

  let close t =
    if not t.readonly then Buffer.clear t.buf;
    Raw.close t.raw

  let auto_flush_limit = Int63.of_int 1_000_000

  let append_substring t buf ~off ~len =
    if t.readonly then raise RO_not_allowed;
    Buffer.add_substring t.buf buf ~off ~len;
    let len = Int63.of_int len in
    t.offset <- t.offset ++ len;
    if t.offset -- t.flushed > auto_flush_limit then flush t

  let append t buf = append_substring t buf ~off:0 ~len:(String.length buf)

  let read t ~off ~len buf =
    let off = t.header ++ off in
    let end_of_value = off ++ Int63.of_int len in
    (if not t.readonly then
       let total_length = t.flushed ++ Int63.of_int (Buffer.length t.buf) in
       (* NOTE: we don't require that [end_of_value <= total_length] in order
          to support short reads on read-write handles (see comment about this
          case below). *)
       if off > total_length then
         raise
           (Index.Corrupted
              (Fmt.str "%s: read at offset %a, after the end of the data (%a)"
                 t.file Int63.pp (off -- t.header) Int63.pp
                 (total_length -- t.header))));

    if t.readonly || end_of_value <= t.flushed then
      (* Value is entirely on disk *)
      Raw.unsafe_read t.raw ~off ~len buf
    else
      (* Must read some data not yet flushed to disk *)
      let requested_from_disk = max 0 (Int63.to_int (t.flushed -- off)) in
      let requested_from_buffer = len - requested_from_disk in
      let read_from_disk =
        if requested_from_disk > 0 then (
          let read = Raw.unsafe_read t.raw ~off ~len:requested_from_disk buf in
          if read <> requested_from_disk then
            raise
              (Index.Corrupted
                 (Fmt.str "%s: read %d bytes at offset %a instead of %d" t.file
                    read Int63.pp (off -- t.header) requested_from_disk));
          read)
        else 0
      in
      let read_from_buffer =
        let src_off = max 0 (Int63.to_int (off -- t.flushed)) in
        let len =
          (* The user may request more bytes than actually exist, in which case
             we read to the end of the write buffer and return a size less than
             [len]. *)
          let available_length = Buffer.length t.buf - src_off in
          min available_length requested_from_buffer
        in
        Buffer.blit ~src:t.buf ~src_off ~dst:buf ~dst_off:requested_from_disk
          ~len;
        len
      in
      read_from_disk + read_from_buffer

  let offset t = t.offset

  (* [read_header t f] is [f ()], which reads the header or the fan of [t]. If
     the file was truncated, it raises [Index.Corrupted]. *)
  let read_header t f =
    try f ()
    with Raw.Not_written ->
      raise
        (Index.Corrupted
           (Fmt.str "%s: the file ends before the end of its header" t.file))

  let get_generation t =
    let i = read_header t (fun () -> Raw.Generation.get t.raw) in
    Log.debug (fun m -> m "get_generation: %a" Int63.pp i);
    i

  (* [t.fan_size] was checked when the file was opened. *)
  let get_fanout t =
    read_header t (fun () -> Raw.Fan.get ~size:(Int63.to_int t.fan_size) t.raw)

  let get_fanout_size t = t.fan_size

  let set_fanout t buf =
    assert (Int63.(equal (of_int (String.length buf)) t.fan_size));
    Raw.Fan.set t.raw buf

  (* [last_complete_entry ~entry_size n] is the end of the last complete entry
     of [entry_size] bytes in [n] bytes of entries. *)
  let last_complete_entry ~entry_size n =
    n -- Int63.rem n (Int63.of_int entry_size)

  (* [recover_log file ~entry_size ~offset ~available] is the end of the last
     complete entry in the [available] bytes of data of the log [file], whose
     header announces [offset] bytes. *)
  let recover_log file ~entry_size ~offset ~available =
    let recovered = last_complete_entry ~entry_size available in
    Log.warn (fun l ->
        l
          "%s: the header announces %a bytes of entries, but the file holds %a \
           bytes of data. The last entries were probably lost in a crash: only \
           the first %a bytes are used."
          file Int63.pp offset Int63.pp available Int63.pp recovered);
    recovered

  module Header = struct
    type header = { offset : int63; generation : int63 }

    let pp ppf { offset; generation } =
      Format.fprintf ppf "{ offset = %a; generation = %a }" Int63.pp offset
        Int63.pp generation

    let get t =
      let Raw.Header.{ offset; generation; _ } =
        read_header t (fun () -> Raw.Header.get t.raw)
      in
      let offset =
        match t.log_entry_size with
        | None -> offset
        | Some entry_size ->
            let available = Raw.size t.raw -- t.header in
            if
              Int63.compare offset Int63.zero < 0
              || Int63.compare available Int63.zero < 0
            then
              raise
                (Index.Corrupted
                   (Fmt.str
                      "%s: the header announces %a bytes of entries, but the \
                       file holds %a bytes of data"
                      t.file Int63.pp offset Int63.pp available))
            else if Int63.compare offset available <= 0 then offset
            else if
              Int63.equal t.offset (last_complete_entry ~entry_size available)
            then (* [check_size] or a previous call already warned. *)
              t.offset
            else recover_log t.file ~entry_size ~offset ~available
      in
      t.offset <- offset;
      let headers = { offset; generation } in
      Log.debug (fun m -> m "[%s] get_headers: %a" t.file pp headers);
      headers

    let set t { offset; generation } =
      let version = current_version in
      Log.debug (fun m ->
          m "[%s] set_header %a" t.file pp { offset; generation });
      Raw.Header.(set t.raw { offset; version; generation })
  end

  let protect_unix_exn = function
    | Unix.Unix_error _ as e -> failwith (Printexc.to_string e)
    | e -> raise e

  let ignore_enoent = function
    | Unix.Unix_error (Unix.ENOENT, _, _) -> ()
    | e -> raise e

  let protect f x = try f x with e -> protect_unix_exn e
  let safe f x = try f x with e -> ignore_enoent e

  let mkdir dirname =
    let rec aux dir k =
      if Sys.file_exists dir && Sys.is_directory dir then k ()
      else (
        if Sys.file_exists dir then safe Unix.unlink dir;
        (aux [@tailcall]) (Filename.dirname dir) (fun () ->
            protect (Unix.mkdir dir) 0o755;
            k ()))
    in
    (aux [@tailcall]) dirname (fun () -> ())

  let raw_file ~flags ~version ~offset ~generation file =
    let x = Unix.openfile file flags 0o644 in
    let raw = Raw.v x in
    let header = { Raw.Header.offset; version; generation } in
    Log.debug (fun m ->
        m "[%s] raw set_header %a" file Header.pp { offset; generation });
    Raw.Header.set raw header;
    Raw.Fan.set raw "";
    Raw.fsync raw;
    raw

  let clear ~generation ?(hook = fun () -> ()) ~reopen t =
    t.offset <- Int63.zero;
    t.flushed <- t.header;
    Buffer.clear t.buf;
    let old = t.raw in

    if reopen then (
      (* Open a fresh file and rename it to ensure atomicity:
         concurrent readers should never see the file disapearing. *)
      let tmp_file = t.file ^ "_tmp" in
      t.raw <-
        raw_file ~version:current_version ~generation ~offset:Int63.zero
          ~flags:Unix.[ O_CREAT; O_RDWR; O_CLOEXEC ]
          tmp_file;
      Unix.rename tmp_file t.file)
    else
      (* Remove the file current file. This allows a fresh file to be
         created, before writing the new generation in the old file. *)
      Unix.unlink t.file;

    hook ();

    (* Set new generation in the old file. *)
    Raw.Header.set old
      { Raw.Header.offset = Int63.zero; generation; version = current_version };
    Raw.close old

  let () = assert (String.length current_version = 8)

  (* The header holds the offset, the version, the generation and the size
     of the fan, on 8 bytes each, then the fan. *)
  let header_fields_size = Int63.of_int 32
  let header_size ~fan_size = header_fields_size ++ fan_size

  (* [check_size ?log_entry_size file raw ~fan_size ~offset] is the offset of
     [file], after a check that the file holds the fan and the data that its
     header announces.

     The last entries of a log can be lost in a crash, after its header was
     written. So if [file] is a log of entries of [log_entry_size] bytes, and
     holds less data than announced, the result is the end of its last
     complete entry. In the other cases of a file too short, [check_size]
     raises [Index.Corrupted]. *)
  let check_size ?log_entry_size file raw ~fan_size ~offset =
    let size = Raw.size raw in
    let corrupted () =
      raise
        (Index.Corrupted
           (Fmt.str
              "%s: the header announces a fan of %a bytes and %a bytes of \
               data, but the file holds %a bytes"
              file Int63.pp fan_size Int63.pp offset Int63.pp size))
    in
    (* The values of the header may be anything: compare them with
       subtractions of the size of the file only, so that the results stay
       exact. *)
    if
      Int63.compare fan_size Int63.zero < 0
      || Int63.compare offset Int63.zero < 0
      || Int63.compare fan_size (size -- header_fields_size) > 0
      || Int63.compare fan_size (Int63.of_int Sys.max_string_length) > 0
    then corrupted ()
    else
      let available = size -- header_fields_size -- fan_size in
      if Int63.compare offset available <= 0 then offset
      else
        match log_entry_size with
        | None -> corrupted ()
        | Some entry_size -> recover_log file ~entry_size ~offset ~available

  (* [check_header ?log_entry_size file raw] is the size of the fan of [file]
     and the offset of its data, after [check_size]. It raises [Raw.Not_written]
     if [file] is shorter than the header, and [Index.Corrupted] if its version
     is not supported. *)
  let check_header ?log_entry_size file raw =
    let version = Raw.Version.get raw in
    if version <> current_version then
      raise
        (Index.Corrupted
           (Fmt.str "%s: unsupported version %s (current version is %s)" file
              version current_version));
    let offset = Raw.Offset.get raw in
    let fan_size = Raw.Fan.get_size raw in
    (fan_size, check_size ?log_entry_size file raw ~fan_size ~offset)

  (* [close_on_error raw f] is [f ()]. If [f ()] raises an exception, [raw] is
     closed before the exception is raised again. *)
  let close_on_error raw f =
    match f () with
    | x -> x
    | exception e ->
        let bt = Printexc.get_raw_backtrace () in
        (try Raw.close raw
         with Unix.Unix_error (err, _, _) ->
           Log.err (fun l ->
               l "Cannot close a file after an error: %s"
                 (Unix.error_message err)));
        Printexc.raise_with_backtrace e bt

  let v_instance ?(flush_callback = fun () -> ()) ?log_entry_size ~readonly
      ~fan_size ~offset file raw =
    let header = header_size ~fan_size in
    {
      header;
      file;
      offset;
      raw;
      readonly;
      log_entry_size;
      fan_size;
      buf = Buffer.create (if readonly then 0 else 4 * 1024);
      flushed = header ++ offset;
      flush_callback;
    }

  let v ?flush_callback ?log_entry_size ~fresh ~generation ~fan_size file =
    let v = v_instance ?flush_callback ?log_entry_size ~readonly:false file in
    mkdir (Filename.dirname file);
    let header =
      { Raw.Header.offset = Int63.zero; version = current_version; generation }
    in
    match Sys.file_exists file with
    | false ->
        let x = Unix.openfile file Unix.[ O_CREAT; O_CLOEXEC; O_RDWR ] 0o644 in
        let raw = Raw.v x in
        close_on_error raw @@ fun () ->
        Raw.Header.set raw header;
        Raw.Fan.set_size raw fan_size;
        v ~fan_size ~offset:Int63.zero raw
    | true -> (
        let x = Unix.openfile file Unix.[ O_EXCL; O_CLOEXEC; O_RDWR ] 0o644 in
        let raw = Raw.v x in
        close_on_error raw @@ fun () ->
        let reset () =
          Raw.Header.set raw header;
          Raw.Fan.set_size raw fan_size;
          Raw.fsync raw;
          v ~fan_size ~offset:Int63.zero raw
        in
        if fresh then reset ()
        else
          match check_header ?log_entry_size file raw with
          | exception Raw.Not_written ->
              (* The file was created just before a crash, and has no
                 entry. *)
              Log.warn (fun l ->
                  l
                    "%s: the file holds %a bytes, less than its header. It was \
                     probably created just before a crash: it is reset to an \
                     empty file."
                    file Int63.pp (Raw.size raw));
              reset ()
          | fan_size, offset ->
              if not (Int63.equal offset (Raw.Offset.get raw)) then (
                Log.warn (fun l -> l "%s: fixing the header" file);
                Raw.Offset.set raw offset;
                Raw.fsync raw);
              v ~fan_size ~offset raw)

  let v_readonly ?log_entry_size file =
    let v = v_instance ?log_entry_size ~readonly:true file in
    mkdir (Filename.dirname file);
    try
      let x = Unix.openfile file Unix.[ O_EXCL; O_CLOEXEC; O_RDONLY ] 0o644 in
      let raw = Raw.v x in
      match
        close_on_error raw (fun () ->
            match check_header ?log_entry_size file raw with
            | fan_size, offset -> Ok (v ~fan_size ~offset raw)
            | exception Raw.Not_written -> Error `No_header)
      with
      | Ok io -> Ok io
      | Error `No_header ->
          (* A file without a header has no entry: a read-write instance may
             be creating it. *)
          Raw.close raw;
          Error `No_file_on_disk
    with
    | Unix.Unix_error (Unix.ENOENT, _, _) ->
        (* The readonly instance cannot open a non existing file. *)
        Error `No_file_on_disk
    | e -> raise e

  let exists = Sys.file_exists
  let size { raw; _ } = (Raw.fstat raw).st_size
  let size_header t = t.header |> Int63.to_int
  let path t = t.file

  module Lock = struct
    type t = { path : string; fd : Unix.file_descr }

    exception Locked of string

    let unsafe_lock op f =
      mkdir (Filename.dirname f);
      let fd =
        Unix.openfile f [ Unix.O_CREAT; Unix.O_RDWR; Unix.O_CLOEXEC ] 0o600
      and pid = string_of_int (Unix.getpid ()) in
      let pid_len = String.length pid in
      try
        Unix.lockf fd op 0;
        if Unix.single_write_substring fd pid 0 pid_len <> pid_len then (
          Unix.close fd;
          failwith "Unable to write PID to lock file")
        else Some fd
      with
      | Unix.Unix_error (Unix.EAGAIN, _, _) ->
          Unix.close fd;
          None
      | e ->
          Unix.close fd;
          raise e

    let with_ic path f =
      let ic = open_in path in
      let a = f ic in
      close_in ic;
      a

    let err_rw_lock path =
      let line = with_ic path input_line in
      let pid = int_of_string line in
      Log.err (fun l ->
          l
            "Cannot lock %s: index is already opened in write mode by PID %d. \
             Current PID is %d."
            path pid (Unix.getpid ()));
      raise (Locked path)

    let lock path =
      Log.debug (fun l -> l "Locking %s" path);
      match unsafe_lock Unix.F_TLOCK path with
      | Some fd -> { path; fd }
      | None -> err_rw_lock path

    let unlock { path; fd } =
      Log.debug (fun l -> l "Unlocking %s" path);
      Unix.close fd

    let pp_dump path =
      match Sys.file_exists path with
      | false -> None
      | true ->
          let contents =
            with_ic path (fun ic ->
                really_input_string ic (in_channel_length ic))
          in
          Some (fun ppf -> Fmt.string ppf contents)
  end
end

module Semaphore = struct
  module S = Semaphore_compat.Semaphore.Binary

  let is_held t =
    let acquired = S.try_acquire t in
    if acquired then S.release t;
    not acquired

  include S

  let acquire n t =
    let x = Mtime_clock.counter () in
    S.acquire t;
    let y = Mtime_clock.count x in
    if Mtime.span_to_s y > 1. then
      Log.warn (fun l -> l "Semaphore %s was blocked for %a" n Mtime.Span.pp y)

  let with_acquire n t f =
    acquire n t;
    Fun.protect ~finally:(fun () -> S.release t) f
end

module Thread = struct
  type 'a t =
    | Async of { thread : Thread.t; result : ('a, exn) result option ref }
    | Value of 'a

  let async f =
    let result = ref None in
    let protected_f x =
      try result := Some (Ok (f x))
      with exn ->
        result := Some (Error exn);
        raise exn
    in
    let thread = Thread.create protected_f () in
    Async { thread; result }

  let yield = Thread.yield
  let return a = Value a

  let await t =
    match t with
    | Value v -> Ok v
    | Async { thread; result } -> (
        let () = Thread.join thread in
        match !result with
        | Some (Ok _ as o) -> o
        | Some (Error exn) -> Error (`Async_exn exn)
        | None -> assert false)
end

module Platform = struct
  module IO = IO
  module Semaphore = Semaphore
  module Thread = Thread
  module Clock = Mtime_clock
  module Progress = Progress
  module Fmt_tty = Fmt_tty
end

module Make (K : Index.Key.S) (V : Index.Value.S) =
  Index.Make (K) (V) (Platform)

module Syscalls = Syscalls

module Private = struct
  module Platform = Platform
  module IO = IO
  module Raw = Raw

  module Make (K : Index.Key.S) (V : Index.Value.S) =
    Index.Private.Make (K) (V) (Platform)
end
