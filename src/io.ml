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

include Io_intf
open! Import

let () =
  Printexc.register_printer (function
    | Corrupted msg -> Some ("Index.Corrupted: " ^ msg)
    | _ -> None)

module Extend (S : S) = struct
  include S

  let read_exactly io ~off ~len buf =
    let n = read io ~off ~len buf in
    if n <> len then
      raise
        (Corrupted
           (Fmt.str "%s: read %d bytes at offset %a instead of %d" (path io) n
              Int63.pp off len))

  let iter ~page_size ~elt_size ?min:(min_off = Int63.zero) ?max:max_off f io =
    if
      elt_size <= 0
      || Int63.(compare (rem page_size (of_int elt_size)) zero) <> 0
    then
      Fmt.invalid_arg "Io.Extend.iter: page size %a, element size %d" Int63.pp
        page_size elt_size;
    let max_off = match max_off with None -> offset io | Some m -> m in
    let rec aux offset =
      let remaining = Int63.sub max_off offset in
      if remaining <= Int63.zero then ()
      else
        let len = Int63.to_int_exn (min remaining page_size) in
        let raw = Bytes.create len in
        read_exactly io ~off:offset ~len raw;
        let page = Bytes.unsafe_to_string raw in
        let rec read_page off =
          if off < len then (
            let elt_off = Int63.(add (of_int off) offset) in
            if len - off < elt_size then
              raise
                (Corrupted
                   (Fmt.str "%s: partial element of %d bytes at offset %a"
                      (path io) (len - off) Int63.pp elt_off));
            f ~off:elt_off ~buf:page ~buf_off:off;
            (read_page [@tailcall]) (off + elt_size))
        in
        read_page 0;
        (aux [@tailcall]) Int63.(add offset page_size)
    in
    (aux [@tailcall]) min_off
end
