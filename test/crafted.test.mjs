// Files made to hurt the reader: sizes that lie, decompression bombs,
// Thrift that arrow-rs would spin on, and schemas wide enough to make
// quadratic work show. Each fails fast with a coded error, in bounded memory.
import assert from "node:assert/strict";
import { test } from "node:test";
import { brotliCompressSync, constants, gzipSync } from "node:zlib";
import { BROTLI, BYTE_ARRAY, GZIP, INT32, SNAPPY, Thrift, boolLists, hiddenBoolLists, parquet } from "./craft.mjs";
import { pq } from "./helpers.mjs";

/** What `f` throws. */
function thrown(f) {
  try {
    f();
  } catch (e) {
    return e;
  }
  assert.fail("nothing was thrown");
}

/** The bytes of the module's memory: it never shrinks, so this is its peak. */
const memory = (r) => r.core.exports.memory.buffer.byteLength;

const MiB = 2 ** 20;
const TWO = Buffer.from([1, 0, 0, 0, 2, 0, 0, 0]);

test("a page that claims 2 GiB, compressed or not, is refused before it is allocated", () => {
  // Snappy: a literal of the eight bytes, the page claiming 2 GiB.
  const r = pq.openParquet(parquet({ rows: 2, codec: SNAPPY, uncompressed: 2 ** 31 - 1, body: Buffer.from([8, 7 << 2, ...TWO]) }));
  const e = thrown(() => r.readColumns([0]));
  assert.equal(e.code, "DTA_TOO_LARGE", e.message);
  assert.ok(memory(r) < 64 * MiB, `${memory(r) / MiB} MiB`);
});

test("a dictionary page that claims 500 million values is refused", () => {
  const r = pq.openParquet(parquet({ rows: 1, dictionary: true, values: 500_000_000, body: Buffer.alloc(4) }));
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_TOO_LARGE");
  assert.ok(memory(r) < 64 * MiB, `${memory(r) / MiB} MiB`);
});

test("gzip and brotli bombs stop at the module's budget", () => {
  // 1 GiB of zeros: gzip as 64 members of 16 MiB (arrow-rs reads them all), brotli in 150 KB.
  const member = gzipSync(Buffer.alloc(16 * MiB), { level: 1 });
  const gzip = Buffer.concat(Array.from({ length: 64 }, () => member));
  const brotli = brotliCompressSync(Buffer.alloc(1024 * MiB), { params: { [constants.BROTLI_PARAM_QUALITY]: 1 } });
  for (const [codec, body] of [
    [GZIP, gzip],
    [BROTLI, brotli],
  ]) {
    const r = pq.openParquet(parquet({ rows: 2, codec, uncompressed: 8, body }));
    assert.equal(thrown(() => r.readColumns([0])).code, "DTA_TOO_LARGE");
    // The budget is 256 MiB and 16 bytes a byte of the file, counting both
    // blocks while a growing buffer is copied.
    assert.ok(memory(r) < 400 * MiB, `codec ${codec}: ${memory(r) / MiB} MiB`);
  }
});

test("lists that claim elements that are not there are refused, not spun on", () => {
  // arrow-rs 60.1 skipped each claimed boolean without reading it, and a
  // double past the end of a page header without noticing: each of these
  // lists took a second or so, and a few hundred would take hours. A list
  // in the footer, in page headers (read as a stream, or whole where an
  // offset index points), of doubles, and lists hidden in a list of booleans.
  const t = performance.now();
  const footer = parquet({ rows: 2, body: TWO, footer: (t) => boolLists(t, 100, 16, 2 ** 28) });
  assert.equal(thrown(() => pq.openParquet(footer)).code, "DTA_CORRUPT");
  for (const o of [{}, { pageIndex: true }]) {
    for (const header of [(t) => boolLists(t, 100, 16, 2 ** 28), (t) => t.head(100, 9).listHead(2 ** 27, 7)]) {
      const r = pq.openParquet(parquet({ rows: 2, body: TWO, header, ...o }));
      assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
    }
  }
  pq.openParquet(parquet({ rows: 2, body: TWO, footer: (t) => hiddenBoolLists(t, 100, 16, 2 ** 28) }));
  assert.ok(performance.now() - t < 1000, `${performance.now() - t} ms`);
});

test("a page header that runs on is cut off, not read to the end of the file", () => {
  // A field of 100 MiB in the header, the file's next 128 MiB.
  const b = parquet({ rows: 2, body: TWO, pad: Buffer.alloc(128 * MiB), header: (t) => t.head(100, 8).varint(100 * MiB) });
  let read = 0;
  const r = new pq.ParquetReader((into, at) => {
    into.set(b.subarray(at, at + into.length));
    read += into.length;
  }, b.length);
  const e = thrown(() => r.readColumns([0]));
  assert.equal(e.code, "DTA_CORRUPT", e.message);
  assert.ok(read < 80 * MiB, `${read / MiB} MiB read`);
});

test("a well-formed file with an offset index reads", () => {
  assert.deepEqual([...pq.openParquet(parquet({ rows: 2, body: TWO, pageIndex: true })).readColumns([0])[0].values], [1, 2]);
});

test("an offset index shared by every column chunk is left out, not decoded once per chunk", () => {
  // 1 MiB of page locations (7 bytes each), which arrow-rs keeps in 24.
  const n = Math.floor(MiB / 7);
  const index = new Thrift().head(1, 9).listHead(n, 12);
  for (let i = 0; i < n; i++) index.inner((t) => t.i64(1, 4).i32(2, 0).i64(3, 0));
  const leaves = Array.from({ length: 64 }, (_, k) => ({ name: `c${k}`, type: INT32, rep: 0 }));
  const r = pq.openParquet(parquet({ rows: 1, body: Buffer.alloc(4), schema: leaves, offsetIndex: index.end() }));
  assert.ok(memory(r) < 128 * MiB, `${memory(r) / MiB} MiB`);
  assert.equal(r.readColumns([63])[0].values[0], 0);
});

test("pages that hold fewer values than the footer says are an error, not zeros", () => {
  const r = pq.openParquet(parquet({ rows: 1000, values: 2, body: TWO }));
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
  const text = [{ name: "s", type: BYTE_ARRAY, rep: 1, ct: 0 }];
  // Definition levels (RLE: one value defined), then "a".
  const s = pq.openParquet(parquet({ rows: 5, values: 1, schema: text, body: Buffer.from([2, 0, 0, 0, 2, 1, 1, 0, 0, 0, 0x61]) }));
  assert.equal(thrown(() => s.readColumns([0])).code, "DTA_CORRUPT");
});

test("many text columns: the first read does not scan the schema once per column", () => {
  const leaves = Array.from({ length: 40000 }, (_, k) => ({ name: `c${k}`, type: BYTE_ARRAY, rep: 1, ct: 0 }));
  const r = pq.openParquet(parquet({ rows: 1, schema: leaves, body: Buffer.from([2, 0, 0, 0, 2, 1, 1, 0, 0, 0, 0x61]) }));
  const t = performance.now();
  assert.deepEqual(r.readColumns([0], { start: 0, count: 1 })[0].values, ["a"]);
  // About 2 s when it did; about 15 ms now.
  assert.ok(performance.now() - t < 500, `${performance.now() - t} ms`);
});

test("many columns of one name whose annotations do not fit: mended in a few reads of the footer", () => {
  const leaves = Array.from({ length: 4000 }, () => ({ name: "x", type: INT32, rep: 1, uuid: true }));
  const t = performance.now();
  const r = pq.openParquet(parquet({ schema: leaves, rowGroup: false, body: Buffer.alloc(0) }));
  // About 4 s when each one was put back in turn; about 50 ms now.
  assert.ok(performance.now() - t < 1000, `${performance.now() - t} ms`);
  assert.equal(r.variables.length, 4000);
});

test("reading many columns does not look each one up in a list", () => {
  // Counted, not timed: Node 24's garbage collector makes a read of
  // hundreds of thousands of columns slow either way.
  const leaves = Array.from({ length: 5000 }, (_, k) => ({ name: `c${k}`, type: INT32, rep: 0 }));
  const r = pq.openParquet(parquet({ rows: 1, schema: leaves, body: Buffer.alloc(4) }));
  const indexOf = Array.prototype.indexOf;
  let scanned = 0;
  Array.prototype.indexOf = function (...args) {
    scanned += this.length;
    return indexOf.apply(this, args);
  };
  try {
    assert.equal(r.readColumns(leaves.map((_, k) => k)).length, 5000);
  } finally {
    Array.prototype.indexOf = indexOf;
  }
  // 12.5 million when each column was looked up in the list of them.
  assert.ok(scanned < 50000, `${scanned} elements scanned`);
});

test("a value label code named like an Object method is not a missing value", () => {
  const profile = JSON.stringify({ version: 1, columns: { x: { value_labels: "s" } }, value_labels: { s: [["constructor", "c"], [1, "one"]] } });
  const r = pq.openParquet(parquet({ body: Buffer.alloc(4), kv: [["dta", profile]] }));
  const labels = r.valueLabels("s");
  assert.ok(labels === undefined || [...labels.keys()].every((k) => typeof k !== "function"), String(labels && [...labels.keys()]));
});
