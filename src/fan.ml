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

type 'a t = { fans : int63 array; mask : int; shift : int }

let equal t t' =
  let rec loop i =
    if i >= Array.length t.fans then true
    else if Int63.equal t.fans.(i) t'.fans.(i) then loop (i + 1)
    else false
  in
  t.mask = t'.mask
  && t.shift = t'.shift
  && Array.length t.fans = Array.length t'.fans
  && loop 0

let log2 a = log a /. log 2.

let v ~hash_size ~entry_size n =
  let entry_sizef = float_of_int entry_size in
  let entries_per_page = 4096. /. entry_sizef in
  let raw_nb_fans = float_of_int n /. entries_per_page in
  (* [import] refuses a fan-out larger than [2^hash_size]. *)
  let size = min hash_size (max 0 (int_of_float (ceil (log2 raw_nb_fans)))) in
  let nb_fans = 1 lsl size in
  let shift = hash_size - size in
  {
    fans = Array.make nb_fans Int63.zero;
    mask = (nb_fans - 1) lsl shift;
    shift;
  }

let nb_fans t = Array.length t.fans
let fan t h = (h land t.mask) lsr t.shift

let search t h =
  let fan = fan t h in
  let low = if fan = 0 then Int63.zero else t.fans.(fan - 1) in
  (low, t.fans.(fan))

let update t hash off =
  let fan = fan t hash in
  t.fans.(fan) <- off

let finalize t =
  let rec loop curr i =
    if i = Array.length t.fans then ()
    else (
      if t.fans.(i) = Int63.zero then t.fans.(i) <- curr;
      loop t.fans.(i) (i + 1))
  in
  loop Int63.zero 0;
  (t :> [ `Read ] t)

let exported_size t = Array.length t.fans * Int63.encoded_size

let export t =
  let encoded_size = exported_size t in
  let buf = Bytes.create encoded_size in
  let rec loop i =
    if i >= Array.length t.fans then ()
    else (
      Int63.encode buf t.fans.(i) ~off:(i * Int63.encoded_size);
      loop (i + 1))
  in
  loop 0;
  Bytes.unsafe_to_string buf

(* [exponent len] is [Some k] if [len = 8 * 2^k], [None] otherwise. [len] may
   come from a file: the loop stops before [8 * 2^k] goes beyond [len], so all
   the values stay exact. *)
let exponent len =
  let rec loop k size =
    (* [size = 8 * 2^k <= len] *)
    if Int63.equal size len then Some k
    else if Int63.compare size (Int63.div len (Int63.of_int 2)) > 0 then None
    else loop (k + 1) (Int63.add size size)
  in
  let size = Int63.of_int Int63.encoded_size in
  if Int63.compare len size < 0 then None else loop 0 size

let import ~hash_size ~entry_size ~data_size ~size:len read =
  match exponent len with
  | None ->
      Error
        (Fmt.str "the fan-out has %a bytes, which is not 8 times a power of 2"
           Int63.pp len)
  | Some size when size > hash_size ->
      (* Up to 1.7.0, [v] could make more than [2^hash_size] fans. Their
         values are not usable: a single fan covers all the entries. *)
      let last = Int63.sub data_size (Int63.of_int entry_size) in
      if Int63.compare last Int63.zero < 0 then
        Error
          (Fmt.str "the data file holds no entry (%a bytes)" Int63.pp data_size)
      else Ok { fans = [| last |]; mask = 0; shift = hash_size }
  | Some size ->
      let buf = read () in
      let nb_fans = 1 lsl size in
      if String.length buf <> nb_fans * Int63.encoded_size then
        Error
          (Fmt.str "the fan-out has %d bytes instead of %a" (String.length buf)
             Int63.pp len)
      else
        let fans =
          Array.init nb_fans (fun i ->
              Int63.decode buf ~off:(i * Int63.encoded_size))
        in
        let rec check i previous =
          if i = nb_fans then Ok ()
          else
            let fan = fans.(i) in
            if Int63.compare fan Int63.zero < 0 then
              Error (Fmt.str "the fan-out has a negative offset at index %d" i)
            else if Int63.compare fan previous < 0 then
              Error (Fmt.str "the fan-out decreases at index %d" i)
            else if Int63.compare fan data_size >= 0 then
              Error
                (Fmt.str
                   "the fan-out points to offset %a, after the end of the data \
                    (%a bytes)"
                   Int63.pp fan Int63.pp data_size)
            else check (i + 1) fan
        in
        Result.map
          (fun () ->
            let shift = hash_size - size in
            let mask = (nb_fans - 1) lsl shift in
            { fans; mask; shift })
          (check 0 Int63.zero)
