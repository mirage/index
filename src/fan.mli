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

type 'a t

val equal : 'a t -> 'a t -> bool
(** The equality function for fanouts. *)

val v : hash_size:int -> entry_size:int -> int -> [ `Write ] t
(** [v ~hash_size ~entry_size n] creates a fan_out for an index with [hash_size]
    and [entry_size], containing [n] elements. *)

val nb_fans : 'a t -> int
(** [nb_fans t] is the number of fans in [t]. *)

val search : [ `Read ] t -> int -> int63 * int63
(** [search t hash] is the interval of offsets containing [hash], if present. *)

val update : [ `Write ] t -> int -> int63 -> unit
(** [update t hash off] updates [t] so that [hash] is registered to be at offset
    [off]. *)

val finalize : [ `Write ] t -> [ `Read ] t
(** Finalizes the update of the fanout. This is mandatory before any [search]
    query. *)

val exported_size : 'a t -> int
(** [exported_size t] is the size of [export t]. This does not actually compute
    the encoding of [t]. *)

val export : [ `Read ] t -> string
(** [export t] is a string encoded form of [t]. *)

val import :
  hash_size:int ->
  entry_size:int ->
  data_size:int63 ->
  size:int63 ->
  (unit -> string) ->
  ([ `Read ] t, string) result
(** [import ~hash_size ~entry_size ~data_size ~size read] is the fan-out of a
    data file of [data_size] bytes, with entries of [entry_size] bytes. The
    fan-out has [size] bytes, and [read ()] reads it. If [t] was created with
    [~hash_size] and [~entry_size] for this data file, and if [data_size] is
    positive,
    [import ~hash_size ~entry_size ~data_size ~size:(Int63.of_int (exported_size t)) (fun () -> export t)]
    is [Ok t].

    [size] must be 8 times a power of 2, and [read] is called only if it is. Up
    to version 1.7.0, {!v} could make more than [2^hash_size] fans: such a
    fan-out is not read, and a single fan covers all the entries. Otherwise, the
    values of the fan-out must be non-negative, non-decreasing and lower than
    [data_size]. In the other cases, the result is [Error msg]. *)
