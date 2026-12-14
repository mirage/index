open! Import

exception Corrupted of string

module type S = sig
  type t

  val v :
    ?flush_callback:(unit -> unit) ->
    ?log_entry_size:int ->
    fresh:bool ->
    generation:int63 ->
    fan_size:int63 ->
    string ->
    t
  (** [v ?flush_callback ?log_entry_size ~fresh ~generation ~fan_size path]
      opens the file [path] for reading and writing.

      [log_entry_size] tells that the file is a log of entries of this size. The
      last entries of a log can be lost in a crash, after its header was
      written. If the file holds less data than its header announces, it is
      opened with its complete entries only, with a warning, and its header is
      fixed. The recovery only looks at the size of the file: there are no
      checksums, so bytes that were never written, such as zeros at the end of
      the file, are taken as entries.

      A file shorter than the header itself has no entry: it was created just
      before a crash. It is reset to an empty file, with a warning. Index
      creates its log empty, and its data file empty at the first merge, or the
      first one after a [clear]. The merged data reaches the disk only by a
      rename, after an fsync. So such a data file can only come from a crash
      during such a merge, and the log still holds all the bindings then.

      Unless [fresh] is true, an existing file raises [Corrupted] if its version
      is not supported, or if it is not a log and is shorter than its header
      says. *)

  val v_readonly :
    ?log_entry_size:int -> string -> (t, [ `No_file_on_disk ]) result
  (** [v_readonly ?log_entry_size path] opens the file [path] for reading. Like
      {!v}, but the header of a log is not fixed: [Header.get] gives the end of
      its complete entries instead. It is [Error `No_file_on_disk] if there is
      no file [path], or if the file is shorter than the header: a read-write
      instance may be creating it, and it has no entry. *)

  val offset : t -> int63
  val read : t -> off:int63 -> len:int -> bytes -> int

  val clear :
    generation:int63 -> ?hook:(unit -> unit) -> reopen:bool -> t -> unit

  val flush : ?no_callback:unit -> ?with_fsync:bool -> t -> unit
  val get_generation : t -> int63
  val set_fanout : t -> string -> unit
  val get_fanout : t -> string
  val get_fanout_size : t -> int63
  val rename : src:t -> dst:t -> unit
  val append : t -> string -> unit
  val append_substring : t -> string -> off:int -> len:int -> unit
  val close : t -> unit

  val size_header : t -> int
  (** [size_header t] is [t]'s header size. *)

  val path : t -> string
  (** [path t] is the path of the file of [t]. *)

  module Lock : sig
    type t

    val lock : string -> t
    val unlock : t -> unit

    val pp_dump : string -> (Format.formatter -> unit) option
    (** To be used for debugging purposes only. *)
  end

  module Header : sig
    type header = { offset : int63; generation : int63 }

    val set : t -> header -> unit
    val get : t -> header
  end

  val exists : string -> bool
  (** [exists name] is true iff there is a pre-existing IO instance called
      [name]. *)

  val size : t -> int
  (** Returns the true size of the underlying data representation in bytes. Note
      that this is not necessarily equal to the total size of {i observable}
      data, which is given by {!offset}.

      To be used for debugging purposes only. *)
end

module type Io = sig
  module type S = S

  exception Corrupted of string
  (** [Corrupted msg] is raised when the contents of a file do not match its
      header, for instance when the file is shorter than its header says. [msg]
      starts with the name of the file. *)

  module Extend (S : S) : sig
    include S with type t = S.t

    val read_exactly : t -> off:int63 -> len:int -> bytes -> unit
    (** [read_exactly t ~off ~len buf] reads [len] bytes at [off] into [buf].

        @raise Corrupted if the file holds fewer than [len] bytes at [off]. *)

    val iter :
      page_size:int63 ->
      elt_size:int ->
      ?min:int63 ->
      ?max:int63 ->
      (off:int63 -> buf:string -> buf_off:int -> unit) ->
      t ->
      unit
    (** [iter ~page_size ~elt_size ?min ?max f t] calls [f] on each element of
        [elt_size] bytes between the offsets [min] and [max] of [t], reading
        [page_size] bytes at a time. [page_size] must be a multiple of
        [elt_size]. [f ~off ~buf ~buf_off] reads the element at [buf_off] in
        [buf], which is at [off] in [t].

        @raise Corrupted
          if [t] is too short, or if the range ends with a partial element.
        @raise Invalid_argument
          if [elt_size] is not positive, or does not divide [page_size]. *)
  end
end
