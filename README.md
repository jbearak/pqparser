# pqparser

A read-only Parquet reader for Node, written in TypeScript over
[arrow-rs](https://github.com/apache/arrow-rs) (the `parquet` crate 60.1)
compiled to WebAssembly.

It replaces the Parquet half of the npm package `@jbearak/dta-parser`
1.1.0 for table-viewer: it
exports the same names, with the same shapes, for everything table-viewer
calls, so table-viewer switches by changing its imports. It is not on
npm: each version is a tarball attached to its
[GitHub release](https://github.com/jbearak/pqparser/releases), which
npm installs from the URL:

    npm install https://github.com/jbearak/pqparser/releases/download/v0.0.5/pqparser-0.0.5.tgz

## Use

```js
const { openParquet } = require("pqparser");         // a file held in memory
const { openParquetFile } = require("pqparser/node"); // a path, or a descriptor the caller owns

const r = openParquetFile("survey.parquet", { nested: "error", int64: "auto", pageCacheBytes: 32 << 20 });
r.info;        // rows, row groups, codecs, writer, key-value entries, warnings
r.variables;   // name, type, format, labels, Parquet types, column kind, chunks (sizes, codec, encodings, statistics)
r.valueLabels("agelab");
r.readColumns([0, "age"], { start: 0, count: 2048 });
r.readRowsAt([5, 900, 5], [0, 1]);
r.close();
```

Opening reads only the footer (and the offset indexes, when there are
any). Each read reads, through `fs.readSync` for a file, only the pages
it needs, so a large file is never read whole.

### Switching table-viewer

In `src/data-source/parquet-source.ts`, import `openParquet` and the
types `ColumnChunk`, `DtaError`, `ParquetOptions`, `ParquetReader`,
`ParquetVariable`, `Statistic`, `TableCell`, `TableColumn` and
`ValueLabels` from `pqparser`; in `file-parquet-source.ts`, `ParquetReader`
from `pqparser` and `openParquetFile` from `pqparser/node`. `formatValue`
(Stata display formats) stays an import from `@jbearak/dta-parser`.

`MISSING`, `isMissing` and `missingValue` are exported too. The 27
missing values are made once per JavaScript realm, under the
`Symbol.for` key that `@jbearak/dta-parser` 2 uses, so a value label set
pqparser reads is keyed by the same objects dta-parser 2 hands out.
dta-parser 1.1.0 makes its own objects, so with 1.1.0 they are equal by
name (`.missing`), not by identity.

## What it reads

What 1.1.0 reads, the way 1.1.0 reads it, for everything table-viewer
reaches: the variables' types (`byte` to `double`, `int64`, `uint8` to
`uint64`, `bool`, `date`, `timestamp`, `time`, `decimal`, `string`,
`binary`, `categorical`), Parquet's physical and logical types, the
column kinds `readColumns` returns, `int64: "auto"` decided from the
footer's statistics, units and time zones (from the `dta` profile or
`ARROW:schema`), and each row group's chunk (sizes, codec, encodings,
dictionary page, null count, minimum and maximum). From the `dta` profile
(see dta-parser's `docs/parquet.md`): the data label, notes, sort order,
variable labels, display formats, value label sets, categoricals with
their levels, and DOUBLE columns written wider because they hold `.a` to
`.z`. `.a` to `.z` are read from tagged NaNs into the missing codes 2 to
27. Codecs: none, snappy, gzip, zstd, brotli, LZ4_RAW and LZ4 (in
Hadoop's framing, or without it, as some writers made it): all but LZO,
which arrow-rs does not read. DECIMAL of up to 15 digits reads as
numbers (a value of more digits than that is an error); of more, as text
with every digit, as 1.1.0 read it.

Beyond 1.1.0 (see "Differences"): FLOAT16 as numbers, GEOMETRY and
GEOGRAPHY as bytes (well-known binary, as pyarrow reads them), and a
logical type newer than arrow-rs as its physical type.

## Differences from 1.1.0

Dropped on purpose:

- **`nested: "skip"`**: refused. Nested columns are in `variables` with
  role `"nested"`, and reading them is an error naming them, as before.
- **`pageCacheBytes`**: accepted and ignored. arrow-rs reads only the
  pages a read needs (with an offset index; without one, it reads the
  page headers before them too) and keeps none, so neighbouring windows
  decompress a page again. `readRowsAt` reads every row asked for in one
  pass, so each page it needs is decompressed once, and skips the rows
  between them rather than decoding them (arrow-rs's `Selectors` policy).
- Not here, since table-viewer does not use them: `openParquetAsync` and
  `AsyncParquetReader`, the writers, `characteristics()`, `notes()`,
  `keyValue()`, `readColumns`' `strings: "dictionary"` and
  `maxStringBytes`, `toDate`, `dtaKey`, `formatValue`, and everything for
  `.dta` files.

Read here and not by 1.1.0:

- FLOAT16 (a `number` column of type `float16`, without statistics),
  GEOMETRY and GEOGRAPHY (bytes), LZ4 in Hadoop's framing, ALP-encoded
  floats, and data pages v2 with no bytes or with repetition levels on a
  flat column.
- Text that is not UTF-8 in a STRING, ENUM or JSON column: each value
  that is not reads with its bad bytes replaced by U+FFFD (1.1.0 refused
  the read). arrow-rs checks STRING columns: the first read that meets
  one reads it again as bytes, and every later read of the file reads
  text so. It checks neither ENUM (read as bytes) nor JSON columns, whose
  values are mended as they are copied out.

From arrow-rs:

- `ColumnChunk.encodings` lists each encoding once, in the order of
  Parquet's enum (arrow-rs keeps them as a set); 1.1.0 kept the footer's
  order. They agree in every fixture; table-viewer only asks whether one
  is present.
- arrow-rs checks the footer more strictly than 1.1.0 did. Where it
  refuses a footer that other readers take, the module mends the footer
  and reads it again:
  - Parquet2.jl writes a DECIMAL's precision and scale only in its
    logical type: they are added.
  - An annotation that does not fit its physical type (UUID on an INT32
    or a FIXED_LEN_BYTE_ARRAY(4), TIMESTAMP on a FIXED_LEN_BYTE_ARRAY(12))
    is dropped, and the column read as its physical type, as
    parquet-testing's README asks of readers; `info.warnings` names the
    column. Only that element's: of the elements with the name arrow-rs
    gives, the first whose annotation, dropped, changes arrow-rs's answer.
    1.1.0 left such a column out.
  - A logical type newer than arrow-rs (on an integer, arrow-rs would
    refuse to read any column) is dropped, and the column read as its
    physical type, as Parquet asks of readers.
  - A column chunk's field of the wrong Thrift type (Dremio writes a list
    as `bloom_filter_length`) is left out, and a dictionary page offset
    of 0 is read as none (the dictionary page is then the chunk's first
    page).
  - A file row count that is not the sum of the row groups' (parquet-rs
    0.3 wrote 0) is taken from the row groups.
  - An offset index that does not read is left out, and so are offset
    indexes that span more than 64 MiB of the file (arrow-rs reads them
    in one piece, gaps included, when the file opens). Without them a
    read reads the page headers before the pages it needs.
- arrow-rs turns INT96 into nanoseconds since 1970 with wrapping
  arithmetic, so a timestamp before 1677 or after 2262 (Spark writes
  9999-12-31 so) comes out wrong. pqparser reads INT96 columns again in
  seconds and makes such a value an error naming its row, as 1.1.0 did.

Neither reads `nation.dict-malformed` from parquet-testing, whose
dictionary pages run past their column chunks (pyarrow reads it).

Damaged files give an `Error` with a `code` (`DTA_CORRUPT` for a damaged
file, `DTA_IO` when the file system fails), never a crash: a panic in
the module stops only that reader's instance of it, and later calls on
that reader say so.

A file cannot make the reader take memory or time out of proportion to
its size:

- The module may hold 256 MiB, and 16 bytes more per byte of the file. A
  page, dictionary or list that claims more (arrow-rs allocates what a
  page header claims, and inflates a gzip or brotli page whole, before it
  checks), or a read that needs more, stops the reader with
  `DTA_TOO_LARGE`. table-viewer reads in blocks far below it.
- arrow-rs's Thrift reader is patched (`vendor/`, see its README): it
  skipped a list of booleans without reading it, and bytes past the end
  of a page header without noticing, so a few bytes claiming billions of
  elements would keep it busy for hours.
- A read may decompress, and allocate, 256 MiB, 64 bytes more per value
  it asks for, 64 more per byte of pages it reads from the file, and 8
  more per byte of text it gives back; more stops the reader with
  `DTA_TOO_LARGE`. A page of a hundred bytes can inflate to 64 MiB, and
  a 2,048-row window over 2,048 row groups of such pages took a minute.
  Real files use a quarter of it at most (see `crafted.test.mjs`).
- Column chunks that share bytes of the file are refused (each would be
  decoded again for every chunk that holds it), and so are row groups of
  negative rows or of more than 2^31 − 1 (arrow-rs counts rows in 32 bits
  in wasm, and read such row groups wrong).
- A column chunk whose `file_path` names another file (as in a
  dataset's `_metadata` file) is refused with `DTA_CORRUPT`, as 1.1.0
  refuses it. Read here, its offsets would give this file's bytes.
- A file of more than 1,000,000 column chunks (row groups times leaf
  columns) is refused with `DTA_TOO_LARGE`. JavaScript keeps about 160
  bytes for each chunk it opens, past the module's budget; a footer of
  4 million chunks took 1.9 GB of heap, and a smaller heap ended Node.
  table-viewer refuses files of more than 400,000.
- Offset indexes are left out when they add up to more than 64 MiB, or
  when one lists pages out of order, overlapping or outside their chunk.
  arrow-rs skips pages by the rows the index gives them but decodes the
  values a page holds, so a page holding other rows shifted the rows
  after it only in reads that decoded it. For a column that does not
  repeat, a page the index locates must be a data page of the values the
  index gives it, and what lies before the first (read as the
  dictionary) must not be a data page; otherwise the read is an error.
- Without an offset index, arrow-rs walks a chunk's page headers, and
  skips a page by a V2 header's `num_rows` but decodes its `num_values`,
  and takes a dictionary page that follows a data page only in reads
  that decode it. For a column that does not repeat, each header is
  checked as arrow-rs reads it: a V2 page whose rows are not its values,
  a data page that takes the chunk past its row group's rows (arrow-rs
  read the rest as the next group's first rows), or a dictionary page
  after a data page, is an error.
- A footer in which a struct gives the same field twice is refused.
  Readers take different copies (arrow-rs the first of two schema
  lists, pyarrow the last), so one file would read as different
  columns in each.
- Mending a footer (see above) decodes it at most 8 times its size and
  16 MiB more in all; past that the footer is refused with arrow-rs's
  error.
- Page headers are read from a 64 KiB window of the file kept between
  pages, not a buffer of their own each, so a read over many small pages
  reads each byte about once.
- Pages that hold fewer values than the footer says are an error, not
  rows of zeros.
- `openParquetFile` opens a path without waiting (a named pipe would wait
  for a writer) and refuses what is not a regular file. A read of a
  file whose size or modification time has changed since it was opened
  is `DTA_IO`, rather than the new file's pages read under the old
  footer.

One thing is in proportion to the rows asked for rather than to the
file: the columns a read gives back are allocated in JavaScript before
any is read. `readColumns` without a `count` asks for every row the row
groups claim, and a few bytes can claim 2^31 − 1 rows (a column of nulls
is one run of levels), so a caller of files it does not trust reads in
windows, as table-viewer does. Output columns longer than JavaScript
can hold are `DTA_TOO_LARGE`, and the calls a read makes to the module are
planned one at a time, so rows that are only claimed fail at the first
call rather than filling the heap.

## Build and test

Needs Rust 1.88 or later with the `wasm32-unknown-unknown` target, a
clang and llvm-ar that target wasm32 (for zstd's C code: Homebrew's llvm
on macOS, `clang` and `llvm` packages on Linux), and Node 24 or later.

    rustup target add wasm32-unknown-unknown
    sh scripts/build-wasm.sh     # build/pqparser.wasm
    npm ci
    npm run build                # dist/, the module embedded brotli-compressed
    npm test

The tests (node:test, `test/`):

- `differential.test.mjs`: every fixture opened with pqparser and with
  1.1.0 (a devDependency at exactly 1.1.0): `info`, `variables` with
  their chunks, value labels, `readColumns` of every column whole and in
  windows across row groups, a variable asked for twice, and `readRowsAt`
  of scattered rows, value for value and missing code for missing code;
  with `int64` `"auto"`, `"bigint"` and `"number"`. The differences above
  are asserted as such.
- `pyarrow.test.mjs`: every fixture against what pyarrow reads from it
  (the JSON beside the fixtures), by the rules of dta-parser's
  `crates/parquet/tests/compat.rs`; for the legacy files, also the `dta`
  profile's labels, formats and value label sets.
- `replay.test.mjs`: table-viewer's own calls, in its order, from opening
  by file descriptor (and from bytes) to closing, against both readers.
- `api.test.mjs`: options, error codes and classes, brotli, missing
  values, named pipes.
- `damaged.test.mjs`: truncated files, garbage, cut footers, and a
  thousand files with bytes changed.
- `crafted.test.mjs`: files written byte by byte (`craft.mjs`) to make
  the reader allocate, spin or scan without bound: pages and dictionaries
  that claim gigabytes, gzip and brotli bombs, row groups of pages that
  inflate a million times, lists of phantom elements, shared column
  chunks and offset indexes, offset indexes that misplace rows, row
  groups past 2^31 rows, short pages, thousands of tiny pages, footers
  that take long mending, statistics of megabytes, and very wide
  schemas; and files from 1.1.0 that compress well, read within the work
  allowed.
- `corpus.test.mjs`: Apache's parquet-testing corpus (70 files, see
  `test/fixtures/parquet-testing/README.md`) against what pyarrow reads
  from it (`scripts/expected.py`), with the exceptions listed in the
  test; and every fixture that gives offset indexes keeps them.

The fixtures are dta-parser's `compat/parquet` files (commit 0ab136d;
see `test/fixtures/README.md`) and Apache's parquet-testing files
(`test/fixtures/parquet-testing/README.md`).

`node scripts/bench.mjs FILE.parquet` times a whole-file `readColumns`
with pqparser and 1.1.0. `python3 scripts/notices.py` writes
`THIRD-PARTY-NOTICES` after the crates change.

## Release

Set `version` in `package.json` (and `package-lock.json`), merge to
main, then tag the merge commit `v` and the version and push the tag.
The release workflow (`.github/workflows/release.yml`) checks that the
tag is `vX.Y.Z`, matches `package.json` and is on main; builds and tests
the package with Rust 1.99.1 on Ubuntu 24.04; and attaches `npm pack`'s
tarball and its SHA-256 to a GitHub release of the tag, made as a draft
and published once both files are attached and the tag still names the
commit that was built. A run refuses a tag that already has a release,
even a draft: if a run fails after making the draft, delete the draft
before running it again.

A consumer's `package-lock.json` records the tarball's sha512, so a
release, once made, is never replaced: a fix is a new version. The wasm
is not reproducible byte for byte (arrow-rs's hashing takes randomness
at compile time), so a tarball built again does not match.

## Size

The module is 4.0 MB (opt-level `"s"`), 923 KB brotli-compressed, which
is how `dist/wasm-data.js` holds it (1.23 MB as base64). The brotli codec
is 1.05 MB of that (420 KB compressed): arrow-rs's codec can also
compress, so brotli's encoder comes along. Without brotli, at opt-level
`"z"` the module was 2.5 MB but reads of numbers took twice as long; at
3, 4.1 MB and no faster than `"s"`.

## Speed

Whole-file `readColumns`, Node 26 on an Apple M-series laptop
(`scripts/bench.mjs`), pqparser against 1.1.0:

| file | first call (module load included) | warm, median |
|---|---|---|
| `hyparquet_delta` (the largest fixture, 600 rows, 76 KB) | 22 ms against 16 ms | 0.95 ms against 0.57 ms |
| 1,000,000 rows, 5 columns, 19 MB, written by 1.1.0 | 100 ms against 136 ms | 69 ms against 98 ms |

Those are 0.0.1's. 0.0.2's larger module (brotli) adds about 8 ms to
the first call, and 0.2 ms (15%) to a warm read of `hyparquet_delta`
(1.2 against 1.4 ms on the same machine and run). `readRowsAt` of 256
scattered rows of a 1,000,000-row file with 262,144-row row groups of
1 MB pages, one DOUBLE column: 10 ms (0.0.1: 170 ms, one pass per run of
nearby rows; 1.1.0, with its page cache: 17 ms).

On small files pqparser is slower: each reader instantiates the module
(0.3 ms), and arrow-rs costs more per read. On large ones it is faster,
except whole columns of doubles (5 ms per million against 2 ms).
table-viewer's 2,048-row windows and scattered rows take about as long as
with 1.1.0.

## Licence

GPL-3.0-only, as `@jbearak/dta-parser`; see `LICENSE`. The crates
compiled into the module, and their licences, are in
`THIRD-PARTY-NOTICES`.
