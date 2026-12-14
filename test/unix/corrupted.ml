(* Tests of the index files that do not match their header. *)

module I = Index
open Common
module Raw = Index_unix.Private.Raw
module IO = Index_unix.Private.IO
module Layout = I.Private.Layout
module Int63 = Optint.Int63

let ( // ) = Filename.concat
let root = "_tests" // "unix.corrupted"

module Context = Common.Make_context (struct
  let root = root
end)

let entry_size = Key.encoded_size + Value.encoded_size

(* [make_index ~merge size] is the root of a closed index which holds [size]
   random bindings, and these bindings. They are in the data file if [merge]
   is true, in the log otherwise. *)
let make_index ~merge size =
  let root = Context.fresh_name "corrupted" in
  let rw =
    Index.v ~cache:(Index.empty_cache ()) ~fresh:true ~log_size:(size + 1) root
  in
  let bindings =
    List.init size (fun _ ->
        let k = Key.v () and v = Value.v () in
        Index.replace rw k v;
        (k, v))
  in
  Index.flush rw;
  if merge then
    Index.try_merge_aux ~force:true rw |> Index.await |> check_completed;
  Index.close rw;
  (root, bindings)

let open_index ~readonly root =
  Index.v ~cache:(Index.empty_cache ()) ~readonly ~log_size:1_000_000 root

(* [truncate path n] removes the last [n] bytes of the file [path]. *)
let truncate path n =
  let size = (Unix.stat path).Unix.st_size in
  Unix.truncate path (size - n)

(* [with_raw path f] calls [f] on a [Raw.t] for the file [path]. *)
let with_raw path f =
  let fd = Unix.openfile path Unix.[ O_RDWR; O_CLOEXEC ] 0o600 in
  Fun.protect ~finally:(fun () -> Unix.close fd) (fun () -> f (Raw.v fd))

(* [shift_offset path n] adds [n] to the offset in the header of [path]. *)
let shift_offset path n =
  with_raw path (fun raw ->
      Raw.Offset.set raw (Int63.add (Raw.Offset.get raw) (Int63.of_int n)))

(* [check_raises_corrupted ~path name f] checks that [f ()] raises [Corrupted],
   with a message about a file whose path starts with [path]. *)
let check_raises_corrupted ~path name f =
  match f () with
  | _ -> Alcotest.failf "%s: Corrupted expected" name
  | exception I.Corrupted msg ->
      if not (String.starts_with ~prefix:path msg) then
        Alcotest.failf "%s: the message %S does not start with %S" name msg path

(* The number of files open by the process. *)
let open_files () = Array.length (Sys.readdir "/dev/fd")

(* [check_corrupted ~root name f] checks that [f ()] raises [Corrupted] about a
   file of the index [root], without leaving any file open. If [f ()] returns
   an index instead, it is closed. *)
let check_corrupted ~root name f =
  let files = open_files () in
  check_raises_corrupted ~path:root name (fun () ->
      let t = f () in
      Index.close t);
  Alcotest.(check int) (name ^ ": open files") files (open_files ())

let check_bindings t bindings =
  List.iter (fun (k, v) -> Index.check_binding t k v) bindings

(** [Corrupted] has a readable printer. *)
let printer () =
  Alcotest.(check string)
    "printer" "Index.Corrupted: file: problem"
    (Printexc.to_string (I.Corrupted "file: problem"))

(** A log whose last entry was lost in a crash, after its header was written, is
    opened with its complete entries. A read-only instance leaves the file as it
    is, a read-write instance fixes its header. *)
let truncated_log () =
  let root, bindings = make_index ~merge:false 10 in
  let path = Layout.log ~root in
  truncate path (entry_size / 2);
  let header_offset () = Int63.to_int (with_raw path Raw.Offset.get) in
  let complete = List.filteri (fun i _ -> i < 9) bindings in
  let lost, _ = List.nth bindings 9 in
  let check_recovered t =
    check_bindings t complete;
    Index.check_not_found t lost
  in
  let t = open_index ~readonly:true root in
  check_recovered t;
  Index.sync t;
  check_recovered t;
  Index.close t;
  Alcotest.(check int) "read-only: header" (10 * entry_size) (header_offset ());
  let t = open_index ~readonly:false root in
  check_recovered t;
  Alcotest.(check int) "read-write: header" (9 * entry_size) (header_offset ());
  let k = Key.v () and v = Value.v () in
  Index.replace t k v;
  Index.close t;
  let t = open_index ~readonly:true root in
  check_recovered t;
  Index.check_binding t k v;
  Index.close t

(** When the data file is truncated after the index was opened, the reads that
    reach the missing entries raise [Corrupted]. *)
let truncated_data () =
  let root, bindings = make_index ~merge:true 100 in
  let t = open_index ~readonly:true root in
  truncate (Layout.data ~root) (50 * entry_size);
  let corrupted =
    List.fold_left
      (fun n (k, v) ->
        match Index.find t k with
        | v' ->
            Alcotest.(check string) "value" v v';
            n
        | exception I.Corrupted _ -> n + 1)
      0 bindings
  in
  Index.close t;
  if corrupted = 0 then Alcotest.fail "no read raised Corrupted"

(** A log whose header gives a length which is not a multiple of the size of the
    entries ends with a partial entry: opening it raises [Corrupted]. *)
let partial_entry () =
  let root, _ = make_index ~merge:false 10 in
  shift_offset (Layout.log ~root) (-1);
  check_corrupted ~root "read-write" (fun () -> open_index ~readonly:false root);
  check_corrupted ~root "read-only" (fun () -> open_index ~readonly:true root)

(** Opening an index whose data file is shorter than its header says raises
    [Corrupted]. *)
let truncated_data_at_open () =
  let root, _ = make_index ~merge:true 100 in
  truncate (Layout.data ~root) entry_size;
  check_corrupted ~root "read-write" (fun () -> open_index ~readonly:false root);
  check_corrupted ~root "read-only" (fun () -> open_index ~readonly:true root)

(** Opening an index whose data file announces a fan larger than the file raises
    [Corrupted], without reading it. *)
let fan_too_large () =
  let root, _ = make_index ~merge:true 100 in
  let path = Layout.data ~root in
  List.iter
    (fun size ->
      with_raw path (fun raw -> Raw.Fan.set_size raw size);
      check_corrupted ~root "read-write" (fun () ->
          open_index ~readonly:false root);
      check_corrupted ~root "read-only" (fun () ->
          open_index ~readonly:true root))
    [ Int63.shift_left Int63.one 40; Int63.max_int ]

(** The fan-out is read with the size of the fan checked when the file was
    opened, even if the header changes later. *)
let fan_size_checked () =
  let root, _ = make_index ~merge:true 100 in
  let path = Layout.data ~root in
  match IO.v_readonly path with
  | Error `No_file_on_disk -> Alcotest.fail "no data file"
  | Ok io ->
      Fun.protect ~finally:(fun () -> IO.close io) @@ fun () ->
      let fan = IO.get_fanout io in
      with_raw path (fun raw ->
          Raw.Fan.set_size raw
            (Int63.add (Raw.Fan.get_size raw) (Int63.of_int entry_size)));
      Alcotest.(check string) "fan-out" fan (IO.get_fanout io)

(** Opening an index whose data file announces a length which is not a multiple
    of the size of the entries raises [Corrupted]. *)
let unaligned_data () =
  let root, _ = make_index ~merge:true 100 in
  shift_offset (Layout.data ~root) (-1);
  check_corrupted ~root "read-write" (fun () -> open_index ~readonly:false root);
  check_corrupted ~root "read-only" (fun () -> open_index ~readonly:true root)

(** A merge that reads a data file truncated after the index was opened raises
    [Corrupted], instead of merging the missing entries. *)
let merge_truncated_data () =
  (* The merge reads the data file by pages of 10_000 entries. Here the data
     fills one page: the read of this page stays within the data that the
     index knows, and only the length of the read shows the truncation. *)
  let merge t =
    Index.replace t (Key.v ()) (Value.v ());
    Index.try_merge_aux ~force:true t |> Index.await
  in
  (* Without truncation, the merge of a whole page works. *)
  let root, _ = make_index ~merge:true 10_000 in
  let t = open_index ~readonly:false root in
  merge t |> check_completed;
  Index.close t;
  let root, _ = make_index ~merge:true 10_000 in
  let files = open_files () in
  let t = open_index ~readonly:false root in
  truncate (Layout.data ~root) (1_000 * entry_size);
  (match merge t with
  | Error (`Async_exn (I.Corrupted _)) -> ()
  | Ok _ -> Alcotest.fail "the merge completed"
  | Error (`Async_exn e) ->
      Alcotest.failf "Corrupted expected, got %s" (Printexc.to_string e));
  check_raises_corrupted ~path:root "filter" (fun () ->
      Index.filter t (fun _ -> true));
  Index.close t;
  Alcotest.(check int) "open files" files (open_files ())

(* [failed_merge ()] is a read-write index whose last merge failed on a
   truncated data file, and the root of this index. The [log_async] file of
   the merge is still open. *)
let failed_merge () =
  let root, _ = make_index ~merge:true 100 in
  let t = open_index ~readonly:false root in
  truncate (Layout.data ~root) (50 * entry_size);
  Index.replace t (Key.v ()) (Value.v ());
  (match Index.try_merge_aux ~force:true t |> Index.await with
  | Error (`Async_exn (I.Corrupted _)) -> ()
  | Ok _ -> Alcotest.fail "the merge completed"
  | Error (`Async_exn e) ->
      Alcotest.failf "Corrupted expected, got %s" (Printexc.to_string e));
  (root, t)

(** [close] closes the [log_async] file of a failed merge. *)
let close_log_async () =
  let files = open_files () in
  let _, t = failed_merge () in
  Index.close t;
  Alcotest.(check int) "open files" files (open_files ())

(** When [clear] fails after it cleared the [log_async] file, [close] does not
    close this file again. *)
let failed_clear () =
  let files = open_files () in
  let root, t = failed_merge () in
  Sys.remove (Layout.data ~root);
  (match Index.clear t with
  | () -> Alcotest.fail "clear succeeded"
  | exception Unix.Unix_error (Unix.ENOENT, _, _) -> ());
  Index.close t;
  Alcotest.(check int) "open files" files (open_files ())

(** A merge that removes all the bindings leaves an empty data file: the index
    is empty, not corrupted. *)
let filter_all () =
  let root, bindings = make_index ~merge:true 100 in
  let check name t =
    List.iter
      (fun (k, _) ->
        Index.check_not_found t k;
        Alcotest.(check bool) (name ^ ": mem") false (Index.mem t k))
      bindings;
    Index.iter (fun _ _ -> Alcotest.failf "%s: a binding was found" name) t
  in
  let t = open_index ~readonly:false root in
  Index.filter t (fun _ -> false);
  check "after the filter" t;
  Index.close t;
  List.iter
    (fun readonly ->
      let t = open_index ~readonly root in
      check (if readonly then "read-only" else "read-write") t;
      Index.close t)
    [ false; true ]

(* [bump_generation path] increments the generation in the header of [path],
   which makes the read-only instances reload all the files. *)
let bump_generation path =
  with_raw path (fun raw ->
      Raw.Generation.set raw (Int63.succ (Raw.Generation.get raw)))

(* [append_byte path] adds a byte at the end of the file [path]. *)
let append_byte path =
  let oc = open_out_gen [ Open_append; Open_binary ] 0o600 path in
  Fun.protect ~finally:(fun () -> close_out oc) (fun () -> output_char oc 'x')

(** A read-only [sync] that fails on a corrupted file leaves the instance
    usable: once the file is repaired, the next [sync] loads it. *)
let ro_sync_after_corruption () =
  let check ~merge ~file =
    let root, bindings = make_index ~merge 100 in
    let t = open_index ~readonly:true root in
    let path = file ~root in
    append_byte path;
    shift_offset path 1;
    bump_generation (Layout.log ~root);
    check_raises_corrupted ~path "sync" (fun () -> Index.sync t);
    shift_offset path (-1);
    Index.sync t;
    check_bindings t bindings;
    Index.close t
  in
  check ~merge:false ~file:Layout.log;
  check ~merge:true ~file:Layout.data

(** A read-only [sync] that fails while it reads new entries of the log does not
    leave outdated values in the LRU. *)
let ro_sync_lru () =
  let root, bindings = make_index ~merge:true 10 in
  let k, _ = List.hd bindings in
  let t = open_index ~readonly:true root in
  let rw = open_index ~readonly:false root in
  let v = Value.v () in
  Index.replace rw k v;
  Index.close rw;
  let path = Layout.log ~root in
  append_byte path;
  shift_offset path 1;
  check_raises_corrupted ~path "sync" (fun () -> Index.sync t);
  (* This puts the value of the data file in the LRU. *)
  ignore (Index.find t k : string);
  shift_offset path (-1);
  Index.sync t;
  Index.check_binding t k v;
  Index.close t

(** When a read-only instance shared through a cache fails to sync, the failed
    handle is not counted: the files are closed with the last valid handle. *)
let cached_ro_sync () =
  let root, _ = make_index ~merge:true 100 in
  let files = open_files () in
  let cache = Index.empty_cache () in
  let open_ro () = Index.v ~cache ~readonly:true ~log_size:1_000_000 root in
  let t = open_ro () in
  let path = Layout.data ~root in
  append_byte path;
  shift_offset path 1;
  bump_generation (Layout.log ~root);
  check_raises_corrupted ~path "open" (fun () -> Index.close (open_ro ()));
  Index.close t;
  Alcotest.(check int) "open files" files (open_files ())

(** When a merge cannot start, because the [log_async] file of a failed merge is
    corrupted, the merge lock is released. *)
let merge_lock_released () =
  let root, t = failed_merge () in
  Index.replace t (Key.v ()) (Value.v ());
  Index.flush t;
  truncate (Layout.log_async ~root) (entry_size / 2);
  check_raises_corrupted ~path:root "merge" (fun () ->
      ignore (Index.try_merge_aux ~force:true t));
  Alcotest.(check bool) "merging" false (Index.is_merging t);
  Index.close t

(** A read-only [sync] that finds a new generation, but no log to load, raises
    [Corrupted]. *)
let ro_sync_without_log () =
  let root, _ = make_index ~merge:true 100 in
  let t = open_index ~readonly:true root in
  let path = Layout.log ~root in
  bump_generation path;
  let hook =
    I.Private.Hook.v (function `Reload_log -> Unix.truncate path 0 | _ -> ())
  in
  check_raises_corrupted ~path "sync" (fun () -> Index.sync' ~hook t);
  Index.close t

(** A read from a read-write IO after the end of its data raises [Corrupted]. *)
let read_after_end () =
  let path = Context.fresh_name "io" // "file" in
  let io = IO.v ~fresh:true ~generation:Int63.zero ~fan_size:Int63.zero path in
  Fun.protect ~finally:(fun () -> IO.close io) @@ fun () ->
  IO.append io "abcd";
  check_raises_corrupted ~path "read" (fun () ->
      IO.read io ~off:(Int63.of_int 10) ~len:1 (Bytes.create 1))

(* [write_log_async ~root bindings] writes [bindings] in the [log_async] file of
   the index [root], as a merge does. *)
let write_log_async ~root bindings =
  let path = Layout.log_async ~root in
  let io = IO.v ~fresh:true ~generation:Int63.zero ~fan_size:Int63.zero path in
  List.iter
    (fun (k, v) -> IO.append io (Key.encode k ^ Value.encode v))
    bindings;
  IO.flush io;
  IO.close io

(** A [log_async] file whose last entry was lost in a crash is opened with its
    complete entries, by read-only and read-write instances. *)
let truncated_log_async () =
  let root, bindings = make_index ~merge:false 10 in
  let async_bindings = List.init 3 (fun _ -> (Key.v (), Value.v ())) in
  let path = Layout.log_async ~root in
  write_log_async ~root async_bindings;
  truncate path (entry_size / 2);
  let complete = bindings @ List.filteri (fun i _ -> i < 2) async_bindings in
  let lost, _ = List.nth async_bindings 2 in
  let check readonly =
    let t = open_index ~readonly root in
    check_bindings t complete;
    Index.check_not_found t lost;
    Index.close t
  in
  check true;
  check false

(* [set_version path s] writes [s] as the version of the file [path]. *)
let set_version path s = with_raw path (fun raw -> Raw.Version.set raw s)

(* [mkdir_p dir] creates the directory [dir] and its missing parents. *)
let rec mkdir_p dir =
  if not (Sys.file_exists dir) then (
    mkdir_p (Filename.dirname dir);
    Unix.mkdir dir 0o755)

(* [set_size path size] creates the file [path] if needed, and sets its size
   to [size]. *)
let set_size path size =
  let fd = Unix.openfile path Unix.[ O_WRONLY; O_CREAT; O_CLOEXEC ] 0o600 in
  Fun.protect
    ~finally:(fun () -> Unix.close fd)
    (fun () -> Unix.ftruncate fd size)

(** A file shorter than its header has no entry: it was probably created just
    before a crash. A read-only instance sees it as empty, and a read-write
    instance resets it. A file with an unsupported version raises [Corrupted].
    No file is left open. *)
let invalid_header () =
  let sizes = [ 0; 10 ] in
  (* [check_open name root ~readonly f] opens the index [root], calls [f] on
     it, closes it, and checks that no file is left open. *)
  let check_open name root ~readonly f =
    let files = open_files () in
    let t = open_index ~readonly root in
    f t;
    Index.close t;
    Alcotest.(check int) (name ^ ": open files") files (open_files ())
  in
  (* A log is created when an index is created. *)
  List.iter
    (fun size ->
      let root = Context.fresh_name "corrupted" in
      let path = Layout.log ~root in
      mkdir_p (Filename.dirname path);
      set_size path size;
      let name = Fmt.str "log of %d bytes" size in
      let k = Key.v () and v = Value.v () in
      check_open (name ^ ", read-only") root ~readonly:true (fun t ->
          Index.check_not_found t k);
      check_open (name ^ ", read-write") root ~readonly:false (fun t ->
          Index.replace t k v);
      Alcotest.(check int)
        (name ^ ": size after the reset")
        (32 + entry_size) (Unix.stat path).Unix.st_size;
      check_open (name ^ ", read-only after the reset") root ~readonly:true
        (fun t -> Index.check_binding t k v))
    sizes;
  (* A [log_async] file is created when a merge starts. *)
  List.iter
    (fun size ->
      let root, bindings = make_index ~merge:true 100 in
      let path = Layout.log_async ~root in
      set_size path size;
      let name = Fmt.str "log_async of %d bytes" size in
      check_open (name ^ ", read-only") root ~readonly:true (fun t ->
          check_bindings t bindings);
      check_open (name ^ ", read-write") root ~readonly:false (fun t ->
          check_bindings t bindings);
      (* The read-write instance moves the entries of the [log_async] file to
         the log, and removes it. *)
      Alcotest.(check bool) (name ^ ": removed") false (Sys.file_exists path))
    sizes;
  (* A data file is created at the first merge, and replaced at its end. The
     bindings are still in the log. *)
  List.iter
    (fun size ->
      let root, bindings = make_index ~merge:false 100 in
      let path = Layout.data ~root in
      set_size path size;
      let name = Fmt.str "data of %d bytes" size in
      check_open (name ^ ", read-only") root ~readonly:true (fun t ->
          check_bindings t bindings);
      check_open (name ^ ", read-write") root ~readonly:false (fun t ->
          check_bindings t bindings);
      Alcotest.(check int)
        (name ^ ": size after the reset")
        32 (Unix.stat path).Unix.st_size;
      check_open (name ^ ", read-only after the reset") root ~readonly:true
        (fun t -> check_bindings t bindings))
    sizes;
  List.iter
    (fun (name, file) ->
      let root, _ = make_index ~merge:true 100 in
      set_version (file ~root) "00000002";
      let name = name ^ " with an unsupported version" in
      check_corrupted ~root (name ^ ", read-write") (fun () ->
          open_index ~readonly:false root);
      check_corrupted ~root (name ^ ", read-only") (fun () ->
          open_index ~readonly:true root))
    [ ("log", Layout.log); ("data", Layout.data) ]

(** A read-only [sync] that finds a data file with an unsupported version raises
    [Corrupted] each time, without leaving the file open. *)
let ro_sync_bad_version () =
  let root, _ = make_index ~merge:true 100 in
  let files = open_files () in
  let t = open_index ~readonly:true root in
  let path = Layout.data ~root in
  set_version path "00000002";
  bump_generation (Layout.log ~root);
  for _ = 1 to 3 do
    check_raises_corrupted ~path "sync" (fun () -> Index.sync t)
  done;
  Index.close t;
  Alcotest.(check int) "open files" files (open_files ())

(** Reading the header or the fan-out of a file that became shorter than its
    header, after it was opened, raises [Corrupted]. *)
let header_after_truncation () =
  let root, _ = make_index ~merge:true 100 in
  let path = Layout.data ~root in
  let io = Result.get_ok (IO.v_readonly path) in
  Fun.protect ~finally:(fun () -> IO.close io) @@ fun () ->
  Unix.truncate path 10;
  check_raises_corrupted ~path "header" (fun () -> IO.Header.get io);
  check_raises_corrupted ~path "generation" (fun () -> IO.get_generation io);
  check_raises_corrupted ~path "fan-out" (fun () -> IO.get_fanout io)

(** A read-only [sync] that finds its log, or its [log_async] file, shorter than
    its header raises [Corrupted]. Once a read-write instance resets the file,
    the next [sync] works. *)
let ro_sync_truncated_header () =
  let check ~file ~bindings ~lost root =
    let path = file ~root in
    let files = open_files () in
    let t = open_index ~readonly:true root in
    check_bindings t (bindings @ lost);
    Unix.truncate path 10;
    check_raises_corrupted ~path "sync" (fun () -> Index.sync t);
    Index.close (open_index ~readonly:false root);
    Index.sync t;
    check_bindings t bindings;
    List.iter (fun (k, _) -> Index.check_not_found t k) lost;
    Index.close t;
    Alcotest.(check int) "open files" files (open_files ())
  in
  let root, bindings = make_index ~merge:true 100 in
  let async_bindings = List.init 3 (fun _ -> (Key.v (), Value.v ())) in
  write_log_async ~root async_bindings;
  check ~file:Layout.log_async ~bindings ~lost:async_bindings root;
  let root, bindings = make_index ~merge:false 100 in
  check ~file:Layout.log ~bindings:[] ~lost:bindings root

(* [set_fanout path fans] writes [fans] as the fan-out of the data file
   [path], whose fan has the same size. *)
let set_fanout path fans =
  let buf = Bytes.create (8 * List.length fans) in
  List.iteri (fun i fan -> Int63.encode buf ~off:(8 * i) fan) fans;
  with_raw path (fun raw -> Raw.Fan.set raw (Bytes.to_string buf))

(** Opening an index whose data file has an invalid fan-out raises [Corrupted]. *)
let invalid_fanout () =
  let root, bindings = make_index ~merge:true 300 in
  let path = Layout.data ~root in
  Alcotest.(check int)
    "300 entries make a fan-out of 4 values" 32
    (Int63.to_int (with_raw path Raw.Fan.get_size));
  let data_size = with_raw path Raw.Offset.get in
  let check name fans =
    set_fanout path fans;
    let open_and_find ~readonly () =
      let t = open_index ~readonly root in
      check_bindings t bindings;
      t
    in
    check_corrupted ~root (name ^ ", read-write")
      (open_and_find ~readonly:false);
    check_corrupted ~root (name ^ ", read-only") (open_and_find ~readonly:true)
  in
  let i = Int63.of_int in
  check "after the end" [ i 0; i 0; i 0; data_size ];
  check "max_int" [ i 0; i 0; i 0; Int63.max_int ];
  check "decreasing" [ i 0; i 400; i 0; i 400 ];
  check "negative" [ Int63.minus_one; i 0; i 0; i 0 ]

(** Opening an index whose fan-out does not have 8 * 2^k bytes raises
    [Corrupted]. *)
let fanout_size () =
  List.iter
    (fun size ->
      let root, _ = make_index ~merge:true 100 in
      let path = Layout.data ~root in
      (* The fan has 8 bytes. The offset of the data is lowered by one entry,
         so that the data fits in the file, after a fan of [size] bytes. *)
      with_raw path (fun raw ->
          Raw.Fan.set_size raw (Int63.of_int size);
          Raw.Offset.set raw
            (Int63.sub (Raw.Offset.get raw) (Int63.of_int entry_size)));
      let check name readonly =
        check_corrupted ~root (Fmt.str "%d bytes, %s" size name) (fun () ->
            open_index ~readonly root)
      in
      check "read-write" false;
      check "read-only" true)
    [ 0; 12; 24 ]

(** The fan-out of an index with a small [hash_size] and many entries is valid. *)
let small_hash_size () =
  let module Fan = I.Private.Fan in
  let fan = Fan.v ~hash_size:2 ~entry_size 1_000_000 in
  Alcotest.(check int) "number of fans" 4 (Fan.nb_fans fan);
  let fan = Fan.finalize fan in
  match
    Fan.import ~hash_size:2 ~entry_size ~data_size:Int63.one
      ~size:(Int63.of_int (Fan.exported_size fan))
      (fun () -> Fan.export fan)
  with
  | Ok fan' -> Alcotest.(check bool) "imported" true (Fan.equal fan fan')
  | Error msg -> Alcotest.fail msg

(** [Fan.import] accepts the fan-outs of 8 * 2^k bytes, and reads them only if
    their size is valid. A fan-out of more than [2^hash_size] fans, which older
    versions could write, is not read: a single fan covers all the entries. *)
let import_fanout_size () =
  let module Fan = I.Private.Fan in
  let data_size = Int63.of_int (10 * entry_size) in
  let import ~read len =
    let name = Fmt.str "%a bytes" Int63.pp len in
    let read () =
      if read then String.make (Int63.to_int len) '\000'
      else Alcotest.failf "%s: the fan-out was read" name
    in
    (name, Fan.import ~hash_size:4 ~entry_size ~data_size ~size:len read)
  in
  let check ~read len expected =
    let name, result = import ~read len in
    Alcotest.(check bool) name expected (Result.is_ok result)
  in
  let i = Int63.of_int in
  List.iter (fun len -> check ~read:true (i len) true) [ 8; 16; 128 ];
  List.iter
    (fun len -> check ~read:false len false)
    [ i 0; i 4; i 12; i 24; i (-8); Int63.max_int; Int63.min_int ];
  List.iter
    (fun len ->
      match import ~read:false len with
      | name, Ok fan ->
          Alcotest.(check int) (name ^ ": number of fans") 1 (Fan.nb_fans fan);
          let low, high = Fan.search fan 7 in
          Alcotest.(check int) (name ^ ": low") 0 (Int63.to_int low);
          Alcotest.(check int)
            (name ^ ": high") (9 * entry_size) (Int63.to_int high)
      | name, Error msg -> Alcotest.failf "%s: %s" name msg)
    [ i 256; Int63.shift_left (i 8) 30 ]

(** Opening a data file whose header announces a fan-out of an invalid size
    raises [Corrupted] without reading the fan-out. *)
let fanout_size_before_read () =
  let root, _ = make_index ~merge:true 100 in
  let path = Layout.data ~root in
  (* The data keeps its offset, after a fan of [fan_size] bytes. *)
  let fan_size = (4 lsl 20) + 8 in
  let offset =
    with_raw path (fun raw ->
        Raw.Fan.set_size raw (Int63.of_int fan_size);
        Int63.to_int (Raw.Offset.get raw))
  in
  Unix.truncate path (32 + fan_size + offset);
  let before = Gc.allocated_bytes () in
  check_corrupted ~root "read-only" (fun () -> open_index ~readonly:true root);
  let allocated = Gc.allocated_bytes () -. before in
  if allocated > float_of_int fan_size then
    Alcotest.failf "the fan-out was read (%.0f bytes allocated)" allocated

module Entry = struct
  type t = string

  let encoded_size = entry_size
  let decode s off = String.sub s off encoded_size
end

module IOArray = I.Private.Io_array.Make (IO) (Entry)

(** A pre-fetch of entries outside the data raises [Corrupted]. *)
let prefetch_outside () =
  let path = Context.fresh_name "io" // "file" in
  let io = IO.v ~fresh:true ~generation:Int63.zero ~fan_size:Int63.zero path in
  Fun.protect ~finally:(fun () -> IO.close io) @@ fun () ->
  IO.append io (String.make (10 * entry_size) 'x');
  let arr = IOArray.v (IOArray.prefetch_buffer ()) io in
  List.iter
    (fun (low, high) ->
      check_raises_corrupted ~path "pre_fetch" (fun () ->
          IOArray.pre_fetch arr ~low:(Int63.of_int low) ~high))
    [
      (-1, Int63.zero);
      (0, Int63.of_int 10);
      (9, Int63.of_int 10);
      (10, Int63.of_int 10);
    ]

(** The system calls check that the bytes they read or write are within the
    buffer. *)
let syscall_bounds () =
  let path = Filename.temp_file "index" "syscalls" in
  let fd = Unix.openfile path Unix.[ O_RDWR; O_CLOEXEC ] 0o600 in
  Fun.protect ~finally:(fun () ->
      Unix.close fd;
      Sys.remove path)
  @@ fun () ->
  let fd_offset = Int63.zero in
  let buffer = Bytes.create 8 in
  List.iter
    (fun (buffer_offset, length) ->
      let name = Fmt.str "offset %d, length %d" buffer_offset length in
      Alcotest.check_raises ("pread, " ^ name)
        (Invalid_argument "Index_unix.Syscalls.pread") (fun () ->
          ignore
            (Index_unix.Syscalls.pread ~fd ~fd_offset ~buffer ~buffer_offset
               ~length)))
    [ (0, -1); (0, 9); (4, 5); (-1, 1); (9, 0); (0, max_int) ];
  List.iter
    (fun (buffer_offset, length) ->
      let name = Fmt.str "offset %d, length %d" buffer_offset length in
      Alcotest.check_raises ("pwrite, " ^ name)
        (Invalid_argument "Index_unix.Syscalls.pwrite") (fun () ->
          ignore
            (Index_unix.Syscalls.pwrite ~fd ~fd_offset ~buffer ~buffer_offset
               ~length)))
    [ (0, -1); (0, 9); (4, 5); (-1, 1); (9, 0) ];
  Alcotest.(check int)
    "valid pread" 0
    (Index_unix.Syscalls.pread ~fd ~fd_offset ~buffer ~buffer_offset:4 ~length:4);
  Alcotest.(check int)
    "valid pwrite" 4
    (Index_unix.Syscalls.pwrite ~fd ~fd_offset ~buffer ~buffer_offset:4
       ~length:4)

let tests =
  [
    ("printer", `Quick, printer);
    ("truncated log", `Quick, truncated_log);
    ("truncated data", `Quick, truncated_data);
    ("truncated data at open", `Quick, truncated_data_at_open);
    ("fan too large", `Quick, fan_too_large);
    ("fan size checked at open", `Quick, fan_size_checked);
    ("partial entry", `Quick, partial_entry);
    ("unaligned data", `Quick, unaligned_data);
    ("merge of truncated data", `Quick, merge_truncated_data);
    ("close of log_async", `Quick, close_log_async);
    ("failed clear", `Quick, failed_clear);
    ("filter of all the bindings", `Quick, filter_all);
    ("read-only sync after corruption", `Quick, ro_sync_after_corruption);
    ("read-only sync and LRU", `Quick, ro_sync_lru);
    ("cached read-only instance", `Quick, cached_ro_sync);
    ("merge lock after a failed start", `Quick, merge_lock_released);
    ("read-only sync without log", `Quick, ro_sync_without_log);
    ("read after the end", `Quick, read_after_end);
    ("truncated log_async", `Quick, truncated_log_async);
    ("invalid header", `Quick, invalid_header);
    ("read-only sync and version", `Quick, ro_sync_bad_version);
    ("header after a truncation", `Quick, header_after_truncation);
    ("read-only sync and truncated header", `Quick, ro_sync_truncated_header);
    ("invalid fan-out", `Quick, invalid_fanout);
    ("size of the fan-out", `Quick, fanout_size);
    ("small hash size", `Quick, small_hash_size);
    ("size of the fan-out at import", `Quick, import_fanout_size);
    ("size of the fan-out before its read", `Quick, fanout_size_before_read);
    ("pre-fetch outside the data", `Quick, prefetch_outside);
    ("bounds of the system calls", `Quick, syscall_bounds);
  ]
