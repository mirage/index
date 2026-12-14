# Unreleased

## Added

- Add the exception `Index.Corrupted`, raised when a file of an index does
  not match its header: the file is shorter than its header says, its data is
  not made of whole entries, or a read goes past the end of the data. `v`,
  `sync`, `find`, `mem`, `iter` and `filter` can raise it. A merge raises
  it in its own thread: `Private.await` returns it, but `replace`, `merge`
  and `try_merge` do not wait for the merge, so it is only an uncaught
  exception of the thread. They raise it directly when the merge cannot
  start. Its message starts with the path of the file (@balat)

## Changed

- Breaking: `Platform.IO` requires a `path` function, for the messages of
  `Corrupted`, and its `v` and `v_readonly` functions take an optional
  `log_entry_size` argument, for the recovery of logs (@balat)
- Breaking: `Private.Io.Extend.iter` takes the size of the elements, and its
  callback no longer returns it (@balat)
- Breaking: a file with an unsupported version raises `Index.Corrupted`
  instead of `Failure`. Callers that catch `Failure`, for instance to turn it
  into a result, see `Corrupted` instead (@balat)
- Breaking: `Private.Fan.import` takes the sizes of the entries, of the data
  file and of the fan-out, and a function that reads the fan-out instead of
  the fan-out itself. It returns an error for an invalid fan-out (@balat)

## Fixed

- A corrupted file raises `Corrupted`, instead of failing an assertion or
  being merged with the bytes that could not be read. A read-only `sync`
  that fails leaves the instance usable: the next `sync` loads the files
  again. `v` closes its files and releases its lock when it fails, and
  `close` also closes the `log_async` file (@balat)
- `Index_unix` checks, when it opens a file, that the file holds the fan and
  the data that its header announces. Otherwise, a data file raises
  `Corrupted` at once, instead of failing at the first read. A log can lose
  its last entries in a crash, after its header was written: it is now
  opened with its complete entries, with a warning, and a read-write
  instance fixes its header. `index-fsck stat` shows the recovered logs
  too. A file shorter than its header, created just before a crash, is
  seen as empty, and a read-write instance resets it, instead of raising
  `Raw.Not_written`. A file with an unsupported version is closed. A
  file that becomes shorter than its header after it was opened raises
  `Corrupted` (@balat)
- Validate the fan-out of the data files when they are opened: a fan-out
  whose values decrease or point after the end of the data, or whose size is
  not 8 times a power of 2, raises `Corrupted`. With a small `hash_size`,
  older versions could write more than `2^hash_size` fans: such a fan-out is
  replaced by a single fan (@balat)
- The `pread` and `pwrite` stubs of `Index_unix.Syscalls` raise
  `Invalid_argument` when the range is not within the buffer, like
  `Unix.read` and `Unix.write` (@balat)

# 1.7.0 (2026-11-13)

## Added

- Add `Stats.merge` and `Stats.merge_in`, to combine the statistics recorded
  by several domains (#404, @lyrm)
- Expose the Unix platform as `Index_unix.Private.Platform`, so that
  `Index.Make` can be applied to it directly (#396, @art-w)
- Document the file format of `Index_unix.Private.Raw` (#380, @tomjridge,
  @balat)

## Changed

- Breaking: OCaml 5.0 or later is now required (#404, @lyrm)
- Breaking: statistics are now recorded per domain, in a `Domain.DLS` key,
  instead of in a global value. `Stats.get` and `Stats.reset_stats` only see
  the calling domain (#404, @lyrm)
- Mirage support: `index` no longer depends on `unix`, and `index.unix` is
  now an optional library (#396, @art-w)
- Breaking: `Platform.S` and `Checks.Platform_args` now require a `Progress`
  and a `Fmt_tty` module, and `Private.Logs.setup` and
  `Private.Logs.setup_term` take an extra `(module Platform.FMT_TTY)`
  argument (#396, @art-w)
- Support cmdliner 2.0.0. Cmdliner 1.1.0 or later is now required (#382,
  @MisterDA, #402, @art-w)

## Fixed

- Lock files are now opened with the `O_CLOEXEC` flag (#394, @vect0r-vicall)
- Read-only instances could return stale values after `sync`. `sync` now
  removes from their LRU the keys of the entries it loads, from the log or
  from the log used during merges. It also holds the lock that `find` takes,
  so that a concurrent `find` cannot cache an outdated value in the middle of
  a `sync` (#398, #399, @art-w, #406, @balat)
- Merges could lose entries, and `iter` could give wrong keys, when values
  are encoded on zero bytes and the key decoder returns its input string
  without copying it, as `Repr.decode_bin` does (#387, @Ngoguey42)
- Concurrent `find`s on distinct instances of the same `Index.Make`
  application, from several threads or domains, could miss bindings: they
  shared the buffer in which they prefetch entries of the data file. Each
  instance now has its own buffer, created with
  `Private.Io_array.prefetch_buffer` and passed to `Private.Io_array.v`
  (#406, @balat)
- `Index_unix.Private.Raw`: reading a truncated header now raises
  `Not_written`, as for a missing header, instead of failing an assertion.
  Writing a version that is not 8 bytes long raises `Invalid_argument`, and a
  write that makes no progress raises `Failure` instead of being dropped
  (#406, @balat)
- Add the missing `logs.threaded` dependency of the Unix tests (#400,
  @anmonteiro)

# 1.6.2 (2023-06-06)

## Changed

- Update for compatibility with `mtime.2.0.0`, which is now the lower bounds
  (#392, @patricoferris)

# 1.6.1 (2022-06-08)

## Added

- Support all version of cmdliner (#386)

## Fixed

- Make `index-bench`'s `bench` executable private, avoiding executable
  name collisions in opam-monorepo projects. (#389, @NathanReb)

# 1.6.0 (2022-02-12)

## Added

- Added a `Raw.Header_prefix` function, for use by libraries that share the
  file format used by `index.unix`. (#378)

# 1.5.0 (2021-11-09)

## Changed

- The benchmarks now use `tezos-base58` instead of `tezos-context-hash` (#367)

- Add an LRU to cache the result of `Index.find` operations. The default LRU
  capacity is 30_000 entries. (#366)

# 1.4.2 (2021-10-15)

## Fixed

- Fix stats recording in `Raw.unsafe_write` (#351)

## Changed

- Changed the implementation of the write-ahead log to significantly reduce its
  memory usage (at the cost of some additional disk IO). (#355)

# 1.4.1 (2021-07-16)

## Fixed

- Proper cleaning of merge file descriptors when aborting a merge (#326)

- Recover from crash of the merge thread. When this happen, the main thread can
  continue to run and will need to recover from the crash before doing a new
  merge. This fixes a critical issue which might cause data loss (#339)

- Make sure that no entries can disappear for read-only instances during
  log_async recovery (#338)

# 1.4.0 (2021-06-16)

## Fixed

- Fixed a crash-consistency bug due to a potential flush of an incomplete entry
  to disk. Entries are now flushed as complete strings. (#301)

- Attempt to recover from `log_async` invariant violations during an explicit
  sync operation, rather than failing immediately. (#329)

## Changed

- Release overly defensive warnings occuring when pre-fetching the disk. (#322)

- Optimised the in-memory representation of index handles and intermediate
  buffers, resulting in a significant reduction in memory use. (#273, #279)

- Benches are now executed 3 times and a new option `nb-exec` has been added (#292)

- `Index.Make` now requires an implementation of a monotonic time source.
  (#321)

- The `Index.Make` functor now takes a single `Platform` argument containing
  all system dependencies (i.e. `IO`, `Clock`, `Semaphore` and `Thread`). The
  `Platform` module holds the necessary types for these modules. (#321, #330)

## Added

- Added benchmarks that replay a trace of index operations. (#300)

- Log reporter for the benches

# 1.3.1 (2021-04-29)

## Fixed

- Reduce allocations during merge (#274, #277)

- Protect concurrent syncs with a lock (#309)

- Fixed a performance issue for `Index.sync` when there is a blocking merge in
  progress: the `log_async` file was not cached properly and fully reloaded
  from disk every time. (#310)

- Release the merge lock if a merge raises an exception (#312)

- Added fsync after `Index.clear` to signal more quickly to read-only instances
  than something has changed in the file (#308)

## Changed

- Specialise `IO.v` to create read-only or read-write instances. (#291)

- `clear` removes the files on disks and opens new ones containing only the
  header. (#288, #307, #317)

# 1.3.0 (2021-01-05)

## Added

- Added `flush_callback` parameter to the creation of a store, to register
  a callback before a flush. This callback can be temporarily disabled by
  `~no_callback:()` to `flush`. (#189, #216)

- Added `Stats.merge_durations` to list the duration of the last 10 merges.
  (#193)

- Added `is_merging` to detect if a merge is running. (#192)

- New `IO.Header.{get,set}` functions to read and write the file headers
  atomically (#175, #204, @icristescu, @CraigFe, @samoht)

- Added a `throttle` configuration option to select the strategy to use
  when the cache are full and an async merge is already in progress. The
  current behavior is the (default) `` `Block_writes`` strategy. The new
  `` `Overcommit_memory`` does not block but continue to fill the cache instead.
  (#209, @samoht)

- Add `IO.exists` obligation for IO implementations, to be used for lazy
  creation of IO instances. (#233, @CraigFe)

- `Index.close` now takes an `~immediately:()` argument. When passed, this
  causes `close` to terminate any ongoing asynchronous merge operation, rather
  than waiting for it to finish. (#185, #234)

- Added `Index.Checks.cli`, which provides offline integrity checking of Index
  stores. (#236)

- `Index.replace` now takes a `~overcommit` argument to postpone a merge. (#253)

- `Index.merge` is now part of the public API. (#253)

- `Index.try_merge` is now part of the public API. `try_merge' is a no-op if
  the number of entries in the write-ahead log is smaller than `log_size`,
  otherwise it's `merge'. (#253 @samoht)

## Changed

- `sync` has to be called by the read-only instance to synchronise with the
  files on disk. (#175)
- Caching of `Index` instances is now explicit: `Index.Make` requires a cache
  implementation, and `Index.v` may be passed a cache to be used for instance
  sharing. The default behaviour is _not_ to share instances. (#188)

## Fixed

- Added values after a clear are found by read-only instances. (#168)
- Fix a race between `merge` and `sync` (#203, @samoht, @CraigFe)
- Fix a potential loss of data if a crash occurs at the end of a merge (#232)
- Fix `Index.iter` to only iterate once over elements persisted on the disk
  (#260, @samoht, @icristescu)

# 1.2.1 (2020-06-24)

## Added

- Added `Index_unix.Syscalls`, a module exposing various Unix bindings for
  interacting with file-systems. (#176)

## Fixed

- Fail when `Index_unix.IO` file version number is not as expected. (#178)

- Fixed creation of an index when an empty `data` file exists. (#173)

# 1.2.0 (2020-02-25)

## Added

- Added `filter`, removing bindings depending on a predicate (#165)

## Changed

- Parameterise `Index.Make` over arbitrary mutex and thread implementations (and
  remove the obligation for `IO` to provide this functionality). (#160, #161)

# 1.1.0 (2019-12-21)

## Changed

- Improve the cooperativeness of the `merge` operation, allowing concurrent read
  operations to share CPU resources with ongoing merges. (#152)

- Improve speed of read operations for read-only instances. (#141)

## Removed

- Remove `force_merge` from `Index.S`, due to difficulties with guaranteeing
  sensible semantics to this function under MRSW access patterns. (#147, #150)

# 1.0.1 (2019-11-29)

## Added

- Provide a better CLI interface for the benchmarks (#130, #133)

## Fixed

- Fix a segmentation fault when using musl <= 1.1.20 by not allocating 64k-byte
  buffers on the thread stack (#132)
- Do not call `pwrite` with `len=0` (#131)
- Clear `log.mem` on `close` (#135)
- Load `log_async` on startup (#136)

# 1.0.0 (2019-11-14)

First stable release.
