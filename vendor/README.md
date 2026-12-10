# vendor

`parquet/` is arrow-rs's `parquet` crate 60.1.0 from crates.io
(Apache-2.0; its `LICENSE.txt` and `NOTICE.txt` are kept), used through
`[patch.crates-io]` in `Cargo.toml`. Left out: `benches/`, `examples/`,
`tests/`, `pytest/`, `src/bin/`, `Cargo.lock`, `CONTRIBUTING.md`, and
the `[[bin]]`, `[[example]]`, `[[test]]` and `[[bench]]` sections of
`Cargo.toml`, none of which the library needs.

Changed (`parquet.patch`, each change marked `pqparser:`):

- `src/parquet_thrift.rs`: arrow-rs skips an unknown Thrift field without
  reading a list's or map's booleans (a boolean element takes a byte; only
  a boolean field takes none), and its stream reader skips bytes past the
  end without noticing. A page header or footer of a few bytes could so
  claim billions of elements and keep the reader busy for hours. Now a
  boolean element is read as a byte, and bytes that end early are an error.
- `src/file/serialized_reader.rs`: arrow-rs takes the rows of each page
  from the offset index and skips pages by it, but decodes the values a
  page holds, so a page that held more or fewer rows than the index gave
  it shifted the rows after it in reads that decoded it, and not in reads
  that skipped it. Now a data page of a column that does not repeat must
  hold the rows the index gives it, or the read is an error.

To check the copy against crates.io (after any cargo build has fetched it):

    diff -ru ~/.cargo/registry/src/*/parquet-60.1.0 vendor/parquet

To go back to crates.io's crate, delete `parquet/` and the
`[patch.crates-io]` section, and run `cargo update -p parquet`.
