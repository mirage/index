No files are shown when running `stat` in a non-existent directory:

  $ ../index_fsck.exe stat ../data/non-existent-store
  >> Getting statistics for store: `../data/non-existent-store'
  {
    "entry_size": "40.0 B",
    "files": {}
  }

Running `stat` on an index after 10 merges:

  $ ../index_fsck.exe stat ../data/random > log.txt 2>&1
  $ sed -Ee 's/"lock": "[0-9]+"/"lock": "<PID>"/g' log.txt
  >> Getting statistics for store: `../data/random'
  {
    "entry_size": "40.0 B",
    "files": {
      "data": {
        "size": "35.6 KiB",
        "offset": 36360,
        "generation": 9,
        "fanout_size": "128.0 B"
      },
      "log": {
        "size": "3.6 KiB",
        "offset": 3680,
        "generation": 9,
        "fanout_size": "0.0 B"
      },
      "lock": "<PID>"
    }
  }

Running `stat` during a merge, when the merge file announces a fan that is
not written yet: the error is printed, and the other files are shown.

  $ cp -R ../data/random merging
  $ chmod -R u+w merging
  $ { printf '\000\000\000\000\000\000\000\000'; printf '00000001';
  >   printf '\000\000\000\000\000\000\000\011';
  >   printf '\000\000\000\000\000\000\000\200'; } > merging/index/merge
  $ ../index_fsck.exe stat merging > log.txt 2>&1
  $ sed -Ee 's/"lock": "[0-9]+"/"lock": "<PID>"/g' log.txt
  >> Getting statistics for store: `merging'
  merging/index/merge: the header announces a fan of 128 bytes and 0 bytes of data, but the file holds 32 bytes
  {
    "entry_size": "40.0 B",
    "files": {
      "data": {
        "size": "35.6 KiB",
        "offset": 36360,
        "generation": 9,
        "fanout_size": "128.0 B"
      },
      "log": {
        "size": "3.6 KiB",
        "offset": 3680,
        "generation": 9,
        "fanout_size": "0.0 B"
      },
      "lock": "<PID>"
    }
  }

A log whose last entry was lost in a crash is shown with its complete
entries. Here, its header announces 3690 bytes of entries, instead of 3680:

  $ cp -R ../data/random crashed
  $ chmod -R u+w crashed
  $ printf '\000\000\000\000\000\000\016\152' |
  >   dd of=crashed/index/log conv=notrunc 2> /dev/null
  $ ../index_fsck.exe stat crashed > log.txt 2>&1
  $ sed -Ee 's/"lock": "[0-9]+"/"lock": "<PID>"/g' log.txt
  >> Getting statistics for store: `crashed'
  crashed/index/log: the header announces 3690 bytes of entries, but the file holds 3680 bytes of data. The last entries were probably lost in a crash: only the first 3680 bytes are used.
  {
    "entry_size": "40.0 B",
    "files": {
      "data": {
        "size": "35.6 KiB",
        "offset": 36360,
        "generation": 9,
        "fanout_size": "128.0 B"
      },
      "log": {
        "size": "3.6 KiB",
        "offset": 3680,
        "generation": 9,
        "fanout_size": "0.0 B"
      },
      "lock": "<PID>"
    }
  }
