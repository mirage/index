Running `integrity-check` on a store whose last entry is out of order: the
error is shown with the entries around it that are in the file.

  $ cp -R ../data/random broken
  $ chmod -R u+w broken
  $ dd if=broken/index/data bs=1 skip=160 count=40 2> /dev/null |
  >   dd of=broken/index/data bs=1 seek=36480 conv=notrunc 2> /dev/null
  $ ../index_fsck.exe integrity-check broken > log.txt 2>&1
  $ grep -c "Found non-monotonic region" log.txt
  1
