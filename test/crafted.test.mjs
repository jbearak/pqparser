// Files made to hurt the reader: sizes that lie, decompression bombs,
// Thrift that arrow-rs would spin on, and schemas wide enough to make
// quadratic work show. Each fails fast with a coded error, in bounded memory.
import assert from "node:assert/strict";
import { test } from "node:test";
import { brotliCompressSync, constants, gzipSync, zstdCompressSync } from "node:zlib";
import { BROTLI, BYTE_ARRAY, GZIP, INT32, SNAPPY, Thrift, boolLists, dataPage, hiddenBoolLists, levels, parquet } from "./craft.mjs";
import { old, pq } from "./helpers.mjs";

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

/** Whether the file's chunks give offset indexes, and whether they were read. */
function offsetIndexes(r) {
  r.core.call((x) => x.pq_meta());
  return JSON.parse(r.core.text()).offsetIndexes;
}

test("a well-formed file with an offset index reads, with it", () => {
  const r = pq.openParquet(parquet({ rows: 2, body: TWO, pageIndex: true }));
  assert.deepEqual([...r.readColumns([0])[0].values], [1, 2]);
  assert.deepEqual(offsetIndexes(r), [true, true]);
});

test("an offset index that names its page twice is left out, not followed", () => {
  // Two locations of the one page, for rows 0 and 1: arrow-rs would read it twice.
  const page = dataPage(2, TWO).length;
  const index = new Thrift().list(1, 12, [0, 1], (t, row) => t.inner((t) => t.i64(1, 4).i32(2, page).i64(3, row))).end();
  const r = pq.openParquet(parquet({ rows: 2, body: TWO, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, false]);
  assert.deepEqual([...r.readColumns([0])[0].values], [1, 2]);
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

test("a page that holds other rows than its offset index gives it is an error, not rows shifted", () => {
  // Page A holds 1 to 4 and page B 5 to 7, but the index gives A rows 0 to 2 and B rows 3 to 5:
  // a read that decoded A gave 4 for row 3, one that skipped it 5.
  const i32 = (...v) => Buffer.from(Int32Array.from(v).buffer);
  const [a, b] = [dataPage(4, i32(1, 2, 3, 4)), dataPage(3, i32(5, 6, 7))];
  const index = new Thrift()
    .list(1, 12, [[4, a.length, 0], [4 + a.length, b.length, 3]], (t, [at, size, row]) => t.inner((t) => t.i64(1, at).i32(2, size).i64(3, row)))
    .end();
  const r = pq.openParquet(parquet({ rows: 6, values: 4, body: i32(1, 2, 3, 4), after: b, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
  assert.equal(thrown(() => r.readRowsAt([2, 3])).code, "DTA_CORRUPT");
  // B holds the three rows it is given.
  assert.deepEqual([...r.readColumns([0], { start: 3, count: 3 })[0].values], [5, 6, 7]);
});

test("a data page v2 is held to its values, not the rows it claims, against its offset index", () => {
  // B claims the 3 rows the index gives it but holds 4 values, which arrow-rs reads as rows.
  const i32 = (...v) => Buffer.from(Int32Array.from(v).buffer);
  const four = i32(4, 5, 6, 7);
  const v2 = new Thrift().i32(1, 3).i32(2, four.length).i32(3, four.length);
  v2.struct(8, (t) => t.i32(1, 4).i32(2, 0).i32(3, 3).i32(4, 0).i32(5, 0).i32(6, 0));
  const [a, b, c] = [dataPage(3, i32(1, 2, 3)), Buffer.concat([v2.end(), four]), dataPage(3, i32(8, 9, 10))];
  const pages = [[4, a.length, 0], [4 + a.length, b.length, 3], [4 + a.length + b.length, c.length, 6]];
  const index = new Thrift().list(1, 12, pages, (t, [at, size, row]) => t.inner((t) => t.i64(1, at).i32(2, size).i64(3, row))).end();
  const r = pq.openParquet(parquet({ rows: 9, values: 3, body: i32(1, 2, 3), after: Buffer.concat([b, c]), offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
  assert.deepEqual([...r.readColumns([0], { start: 6, count: 3 })[0].values], [8, 9, 10]);
});

test("a data page before a chunk's first indexed page, where arrow-rs reads the dictionary, is an error", () => {
  // A (1 to 3) sits where the dictionary would be, B (5 to 7) is indexed as rows 0 to 2.
  const i32 = (...v) => Buffer.from(Int32Array.from(v).buffer);
  const [a, b] = [dataPage(3, i32(1, 2, 3)), dataPage(3, i32(5, 6, 7))];
  const index = new Thrift().list(1, 12, [[4 + a.length, b.length, 0]], (t, [at, size, row]) => t.inner((t) => t.i64(1, at).i32(2, size).i64(3, row))).end();
  const r = pq.openParquet(parquet({ rows: 3, body: i32(1, 2, 3), after: b, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
});

test("a page type read past 32 bits is read as arrow-rs reads it", () => {
  // 0x1FFFFFFFF: arrow-rs ZigZag-decodes it in 64 bits and cuts to 0, a data page;
  // cut to 32 bits first it was i32::MIN, which passed as no data page.
  const i32 = (...v) => Buffer.from(Int32Array.from(v).buffer);
  // The slot as parquet() writes it: its header and three values.
  const head = new Thrift().head(1, 5).varint(0x1ffffffffn).i32(2, 12).i32(3, 12).struct(5, (t) => t.i32(1, 3).i32(2, 0).i32(3, 3).i32(4, 3));
  const slot = head.end().length + 12;
  const b = dataPage(3, i32(5, 6, 7));
  const index = new Thrift().list(1, 12, [[4 + slot, b.length, 0]], (t, [at, size, row]) => t.inner((t) => t.i64(1, at).i32(2, size).i64(3, row))).end();
  const r = pq.openParquet(parquet({ rows: 3, body: i32(1, 2, 3), typeWire: 0x1ffffffffn, after: b, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
});

test("an indexed page whose header has a field of a type arrow-rs skips (a UUID) reads", () => {
  const uuid = (t) => t.head(9, 13).bytes(Buffer.alloc(15)); // a varint 15, then 15 zero bytes: 16 bytes
  const head = new Thrift().i32(1, 0).i32(2, TWO.length).i32(3, TWO.length).struct(5, (t) => t.i32(1, 2).i32(2, 0).i32(3, 3).i32(4, 3));
  const page = uuid(head).end().length + TWO.length;
  const index = new Thrift().list(1, 12, [0], (t) => t.inner((t) => t.i64(1, 4).i32(2, page).i64(3, 0))).end();
  const r = pq.openParquet(parquet({ rows: 2, body: TWO, header: uuid, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.deepEqual([...r.readColumns([0])[0].values], [1, 2]);
});

test("an indexed page whose header gives its values twice is an error", () => {
  // arrow-rs takes the second count (4); the index gives the page 3 rows.
  const i32 = (...v) => Buffer.from(Int32Array.from(v).buffer);
  const body = i32(1, 2, 3, 4);
  const header = (t) => t.struct(5, (t) => t.i32(1, 4).i32(2, 0).i32(3, 3).i32(4, 3));
  // The page as parquet() writes it: its header, with the second count, and the values.
  const head = new Thrift().i32(1, 0).i32(2, body.length).i32(3, body.length).struct(5, (t) => t.i32(1, 3).i32(2, 0).i32(3, 3).i32(4, 3));
  const page = header(head).end().length + body.length;
  const index = new Thrift().list(1, 12, [0], (t) => t.inner((t) => t.i64(1, 4).i32(2, page).i64(3, 0))).end();
  const r = pq.openParquet(parquet({ rows: 3, values: 3, body, header, offsetIndex: index }));
  assert.deepEqual(offsetIndexes(r), [true, true]);
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
});

test("a caller that sorts info.rowGroups does not change what a read gives", () => {
  const r = pq.openParquet(parquet({ rows: 2, groups: 3, body: TWO }));
  r.info.rowGroups.sort((a, b) => b.firstRow - a.firstRow);
  assert.deepEqual(r.readRows(0, 6).flat(), [1, 2, 1, 2, 1, 2]);
  assert.deepEqual(r.readRows(4, 1).flat(), [1]);
  assert.deepEqual(r.readRowsAt([5, 0]).flat(), [2, 1]);
});

test("pages that hold fewer values than the footer says are an error, not zeros", () => {
  const r = pq.openParquet(parquet({ rows: 1000, values: 2, body: TWO }));
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_CORRUPT");
  const text = [{ name: "s", type: BYTE_ARRAY, rep: 1, ct: 0 }];
  // Definition levels (RLE: one value defined), then "a".
  const s = pq.openParquet(parquet({ rows: 5, values: 1, schema: text, body: Buffer.from([2, 0, 0, 0, 2, 1, 1, 0, 0, 0, 0x61]) }));
  assert.equal(thrown(() => s.readColumns([0])).code, "DTA_CORRUPT");
});

test("pages that hold more values than their row group's rows are an error, not the next group's first rows", () => {
  // Two row groups of 3 rows, each chunk two pages of 2 values: a whole read
  // gave row 3 as group 1's 13, and a window from row 3 gave group 2's 10.
  const ints = (...v) => Buffer.from(Int32Array.from(v).buffer);
  const r = pq.openParquet(parquet({ rows: 3, groups: 2, values: 2, body: ints(10, 11), after: dataPage(2, ints(12, 13)) }));
  for (const read of [() => r.readColumns([0]), () => r.readColumns([0], { start: 2, count: 1 }), () => r.readRowsAt([0, 3])]) {
    assert.equal(thrown(read).code, "DTA_CORRUPT");
  }
  // A window within the second group, which reads only its first page, still reads.
  assert.deepEqual([...r.readColumns([0], { start: 3, count: 1 })[0].values], [10]);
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
  // By name too (findIndex over the variables per name was as many).
  const findIndex = Array.prototype.findIndex;
  scanned = 0;
  Array.prototype.findIndex = function (...args) {
    scanned += this.length;
    return findIndex.apply(this, args);
  };
  try {
    assert.equal(r.readColumns(leaves.map((l) => l.name)).length, 5000);
  } finally {
    Array.prototype.findIndex = findIndex;
  }
  assert.ok(scanned < 50000, `${scanned} elements scanned by name`);
});

test("a value label code named like an Object method is not a missing value", () => {
  const profile = JSON.stringify({ version: 1, columns: { x: { value_labels: "s" } }, value_labels: { s: [["constructor", "c"], [1, "one"]] } });
  const r = pq.openParquet(parquet({ body: Buffer.alloc(4), kv: [["dta", profile]] }));
  const labels = r.valueLabels("s");
  assert.ok(labels === undefined || [...labels.keys()].every((k) => typeof k !== "function"), String(labels && [...labels.keys()]));
});

test("pages that inflate far past their bytes stop a read early, for every codec that can", () => {
  // 2,048 row groups of one row, each its own page of a few bytes that
  // inflates to 16 MiB: a window of them took 16 s (64 MiB pages, a
  // minute), decompressing 32 GiB.
  const zeros = Buffer.alloc(16 * MiB);
  for (const [codec, body] of [
    [BROTLI, brotliCompressSync(zeros, { params: { [constants.BROTLI_PARAM_QUALITY]: 11 } })],
    [6, zstdCompressSync(zeros)],
    [GZIP, gzipSync(zeros, { level: 9 })],
  ]) {
    const r = pq.openParquet(parquet({ rows: 1, groups: 2048, codec, uncompressed: zeros.length, body }));
    const t = performance.now();
    const e = thrown(() => r.readColumns([0], { start: 0, count: 2048 }));
    assert.equal(e.code, "DTA_TOO_LARGE", e.message);
    assert.match(e.message, /decompress far more than it reads/);
    assert.ok(performance.now() - t < 3000, `codec ${codec}: ${performance.now() - t} ms`);
  }
});

test("column chunks that share bytes are refused", () => {
  // Every chunk the one page: each would be decoded again for every chunk.
  const columns = [0, 1].map((k) => ({ name: `c${k}`, type: INT32, rep: 0 }));
  for (const o of [{ schema: columns }, { groups: 2 }]) {
    const e = thrown(() => pq.openParquet(parquet({ rows: 2, body: TWO, shared: true, ...o })));
    assert.equal(e.code, "DTA_CORRUPT", e.message);
    assert.match(e.message, /share bytes/);
    assert.deepEqual([...pq.openParquet(parquet({ rows: 2, body: TWO, ...o })).readColumns([0], { start: 0, count: 2 })[0].values], [1, 2]);
  }
});

test("a whole read of one large page fetches and decodes it once, not once per call", () => {
  // One page of 2^20 INT32 rows (4 MB), read in calls of 2^18 rows: each
  // call's reader fetched and decoded the page again, so its bytes were
  // read 4 times (and a page of 2^22 rows 16 times: quadratic).
  const n = 1 << 20;
  const body = Buffer.from(Int32Array.from({ length: n }, (_, i) => i - 5).buffer);
  const b = parquet({ rows: n, values: n, body });
  let read = 0;
  const r = new pq.ParquetReader((into, at) => {
    into.set(b.subarray(at, at + into.length));
    read += into.length;
  }, b.length);
  read = 0;
  const [c] = r.readColumns([0]);
  assert.ok(read < 1.5 * b.length, `${read} bytes read of a file of ${b.length}`);
  assert.deepEqual([c.values[0], c.values[n >> 1], c.values[n - 1]], [-5, (n >> 1) - 5, n - 6]);
  // Windows, rows asked for apart, and the whole again agree with it.
  assert.deepEqual([...r.readColumns([0], { start: 300000, count: 500000 })[0].values], [...c.values.subarray(300000, 800000)]);
  const rows = [5, 262143, 262144, 262145, 600000, 600001, n - 1];
  assert.deepEqual(r.readRowsAt(rows).map((row) => row[0]), rows.map((i) => c.values[i]));
  assert.deepEqual([...r.readColumns([0])[0].values], [...c.values]);
});

test("INT96 timestamps in one large page are fetched about twice in a whole read, and one past 2262 in a later call is still refused", () => {
  // The values are read again in seconds to find those nanoseconds do not
  // hold; that second reader too was made anew for every call.
  const n = (1 << 18) + 3;
  const file = (lastDay) => {
    const body = Buffer.alloc(12 * n);
    for (let i = 0; i < n; i++) body.writeUInt32LE(i === n - 1 ? lastDay : 2440588, 12 * i + 8);
    return parquet({ rows: n, values: n, schema: [{ name: "t", type: 3, rep: 0 }], type: 3, body });
  };
  const b = file(2440589);
  let read = 0;
  const r = new pq.ParquetReader((into, at) => {
    into.set(b.subarray(at, at + into.length));
    read += into.length;
  }, b.length);
  read = 0;
  const [c] = r.readColumns([0]);
  assert.ok(read < 2.5 * b.length, `${read} bytes read of a file of ${b.length}`);
  assert.deepEqual([c.values[0], c.values[n - 1]], [0n, 86400000000000n]);
  // 9999-12-31 in the last row, the second call's.
  const e = thrown(() => pq.openParquet(file(5373484)).readColumns([0]));
  assert.equal(e.code, "DTA_INVALID", e.message);
  assert.match(e.message, new RegExp(`row ${n} is \\d+ seconds from 1970`));
});

test("INT96 timestamps in many pages of a row group larger than a call read in every call", () => {
  // The read's reader and the INT96 check's go on from call to call, each
  // through the chunk's pages; the place each had reached was kept as one,
  // so the next call found the other's, and refused a valid file ("a page
  // header ... where none begins"). A dictionary of 2000-01-01 (and, with
  // `late`, 9999-12-31), then pages of 1,000 codes each, RLE: a run of
  // 1,000 zeros (the last page's last code 1, with `late`).
  const n = 300_000;
  const per = 1000;
  const page = (codes) => {
    const body = Buffer.from(codes.b);
    return [new Thrift().i32(1, 0).i32(2, body.length).i32(3, body.length).struct(5, (t) => t.i32(1, per).i32(2, 8).i32(3, 3).i32(4, 3)).end(), body];
  };
  const file = (late) => {
    const days = [2451545, ...(late ? [5373484] : [])];
    const dictionary = Buffer.alloc(12 * days.length);
    days.forEach((d, i) => dictionary.writeUInt32LE(d, 12 * i + 8));
    const pages = [];
    for (let i = 0; i < n / per; i++) {
      const last = late && i === n / per - 1;
      pages.push(...page(last ? new Thrift().byte(1).varint((per - 1) << 1).byte(0).varint(1 << 1).byte(1) : new Thrift().byte(1).varint(per << 1).byte(0)));
    }
    return parquet({ rows: n, values: days.length, dictionary: true, schema: [{ name: "t", type: 3, rep: 0 }], type: 3, body: dictionary, after: Buffer.concat(pages) });
  };
  const b = file(false);
  const [c] = pq.openParquet(b).readColumns([0]);
  assert.equal(c.values.length, n);
  assert.ok(c.values.every((v) => v === 946684800000000000n));
  assert.deepEqual(pq.openParquet(b).readRows(n - 2, 2), [[946684800000000000n], [946684800000000000n]]);
  // 9999-12-31 in the last row, the second call's, is still found.
  const e = thrown(() => pq.openParquet(file(true)).readColumns([0]));
  assert.equal(e.code, "DTA_INVALID", e.message);
  assert.match(e.message, new RegExp(`row ${n} is \\d+ seconds from 1970`));
});

test("text found not to be UTF-8 in a later call of a read is mended there, the rows before kept", () => {
  // One page of 2^18 + 3 values, the last not UTF-8: the read goes on from
  // the call that found it with text read as bytes.
  const n = (1 << 18) + 3;
  const value = (v) => Buffer.concat([Buffer.from(Uint32Array.of(v.length).buffer), v]);
  const a = value(Buffer.from("a"));
  const body = Buffer.concat([...Array.from({ length: n - 1 }, () => a), value(Buffer.from([0x62, 0xff]))]);
  const b = parquet({ rows: n, values: n, schema: [{ name: "s", type: BYTE_ARRAY, rep: 0, ct: 0 }], type: BYTE_ARRAY, body });
  const [c] = pq.openParquet(b).readColumns([0]);
  assert.equal(c.values.length, n);
  assert.ok(c.values.slice(0, n - 1).every((v) => v === "a"));
  assert.equal(c.values[n - 1], "b\uFFFD");
  assert.deepEqual(pq.openParquet(b).readRows(n - 2, 2), [["a"], ["b\uFFFD"]]);
});

test("a window over many small pages reads each byte of the file about once", () => {
  // Each page header was read through a buffer of its own, 64 KiB a page:
  // 12 GB for a window of 200,000 pages of a 4 MB file.
  const n = 50000;
  const one = dataPage(1, Buffer.from([1, 0, 0, 0]));
  const b = parquet({ rows: n, values: 1, body: Buffer.from([1, 0, 0, 0]), after: Buffer.concat(Array.from({ length: n - 1 }, () => one)) });
  let read = 0;
  const r = new pq.ParquetReader((into, at) => {
    into.set(b.subarray(at, at + into.length));
    read += into.length;
  }, b.length);
  read = 0;
  assert.equal(r.readColumns([0], { start: n - 2048, count: 2048 })[0].values.length, 2048);
  assert.ok(read < 2 * b.length, `${read} bytes read of a file of ${b.length}`);
  // Two columns read in turn, a page each (the footer's sizes make batches
  // of one row): each header read takes a few dozen bytes, not 64 KiB.
  const m = 20000;
  const two = [0, 1].map((k) => ({ name: `c${k}`, type: INT32, rep: 0 }));
  const c = parquet({ rows: m, values: 1, schema: two, body: Buffer.from([1, 0, 0, 0]), after: Buffer.concat(Array.from({ length: m - 1 }, () => one)), chunkUncompressed: 2 ** 40 });
  read = 0;
  const s = new pq.ParquetReader((into, at) => {
    into.set(c.subarray(at, at + into.length));
    read += into.length;
  }, c.length);
  read = 0;
  assert.equal(s.readColumns([0, 1], { start: m - 2048, count: 2048 })[1].values.length, 2048);
  assert.ok(read < 4 * c.length, `${read} bytes read of a file of ${c.length}`);
});

test("a row group of more rows than wasm32 counts is refused, not read wrong", () => {
  // arrow-rs counts rows in 32 bits here: three pages of 2^31 - 1 nulls,
  // then 1 to 12, read the last 12 rows as nulls; a row group of 2^31
  // rows read none.
  const big = 2 ** 31 - 1;
  const twelve = Buffer.alloc(48);
  for (let i = 0; i < 12; i++) twelve.writeInt32LE(i + 1, 4 * i);
  const nulls = levels([[big, 0]]);
  const x = [{ name: "x", type: INT32, rep: 1 }];
  const last = dataPage(12, Buffer.concat([levels([[12, 1]]), twelve]));
  const huge = parquet({ rows: 3 * big + 12, values: big, schema: x, body: nulls, after: Buffer.concat([dataPage(big, nulls), dataPage(big, nulls), last]) });
  assert.equal(thrown(() => pq.openParquet(huge)).code, "DTA_TOO_LARGE");
  const seven = dataPage(1, Buffer.concat([levels([[1, 1]]), Buffer.from([7, 0, 0, 0])]));
  const at = (rows, groups) => parquet({ rows, groups, values: rows - 1, schema: x, body: levels([[rows - 1, 0]]), after: seven });
  assert.equal(thrown(() => pq.openParquet(at(big + 1, 1))).code, "DTA_TOO_LARGE");
  // Three row groups of 2^31 - 1 rows each, more than 2^32 in all, read right.
  const r = pq.openParquet(at(big, 3));
  const cells = (rows) => r.readRowsAt(rows).map((row) => row[0]?.missing ?? row[0]);
  assert.deepEqual(cells([0, big - 1, 2 * big - 1, 3 * big - 2, 3 * big - 1]), [".", 7, 7, ".", 7]);
  assert.deepEqual([...r.readColumns([0], { start: 3 * big - 2, count: 2 })[0].values], [NaN, 7]);
  // Exactly 2^32 rows in all: arrow-rs, taking the file's count in 32 bits, read none.
  const g = 2 ** 30;
  const four = pq.openParquet(parquet({ rows: g, groups: 4, values: g - 1, schema: x, body: levels([[g - 1, 0]]), after: seven }));
  assert.equal(four.info.nobs, 2 ** 32);
  assert.deepEqual(four.readRowsAt([g - 1, 2 ** 32 - 1]).map((row) => row[0]), [7, 7]);
  // As rows of no columns: more than an array holds, a coded error.
  assert.equal(thrown(() => four.readRows(0, 2 ** 32, [])).code, "DTA_TOO_LARGE");
});

test("a footer of more columns than the chunk cap, and no row groups, is refused, not opened until Node runs out of heap", () => {
  // No row groups, so no column chunks for the 1M-chunk cap to count: 4.5
  // million columns (a 104 MB file) ended Node at a 2 GB heap as it opened.
  const footer = (n) => {
    const head = new Thrift().i32(1, 1);
    head.head(2, 9).listHead(n + 1, 12);
    head.inner((t) => t.binary(4, "schema").i32(5, n));
    const leaf = Buffer.from(new Thrift().i32(1, INT32).i32(3, 0).binary(4, "c").end());
    const tail = new Thrift();
    tail.last[0] = 2;
    tail.i64(3, 0).head(4, 9).byte(0x0c); // an empty list of row groups
    const meta = Buffer.concat([Buffer.from(head.b), Buffer.alloc(leaf.length * n).fill(leaf), Buffer.from(tail.end())]);
    const len = Buffer.alloc(4);
    len.writeUInt32LE(meta.length);
    return Buffer.concat([Buffer.from("PAR1"), meta, len, Buffer.from("PAR1")]);
  };
  const e = thrown(() => pq.openParquet(footer(1_000_001)));
  assert.equal(e.code, "DTA_TOO_LARGE", e.message);
  assert.match(e.message, /1000001 columns, more than the 1000000/);
  assert.equal(pq.openParquet(footer(3)).variables.length, 3);
});

test("a DECIMAL of more digits than a double holds is refused, as in 1.1.0, not rounded or wrapped around", () => {
  // DECIMAL(10, s), read as numbers. 2^128 + 5 in 32 bytes read as 5, and
  // 2^53 + 1 as 2^53.
  const fixed = (v, n) => {
    const b = Buffer.alloc(n);
    for (let i = n - 1, x = BigInt.asUintN(8 * n, v); i >= 0; i--, x >>= 8n) b[i] = Number(x & 255n);
    return b;
  };
  const cases = [
    [2n ** 128n + 5n, 0, 32, "340282366920938463463374607431768211461"],
    [2n ** 53n + 1n, 0, 8, "9007199254740993"],
    [-(10n ** 15n) - 1n, 2, 16, "-10000000000000.01"],
    [10n ** 15n + 1n, 0, 8, "1000000000000001"],
    [10n ** 15n - 1n, 0, 16, null],
    [-(10n ** 30n), 2, 32, null],
    [123456789012345n * 10n ** 20n, 0, 16, null],
  ];
  for (const [v, scale, n, refused] of cases) {
    // INT64 (little-endian) for 8 bytes, else FIXED_LEN_BYTE_ARRAY.
    const leaf = n === 8 ? { type: 2 } : { type: 7, len: n };
    const body = n === 8 ? fixed(v, 8).reverse() : fixed(v, n);
    const b = parquet({ rows: 1, schema: [{ name: "d", rep: 0, ct: 5, scale, precision: 10, ...leaf }], type: leaf.type, body, values: 1 });
    const read = (m) => {
      try {
        return m.openParquet(b).readColumns([0])[0].values[0];
      } catch (e) {
        return e;
      }
    };
    const [ours, theirs] = [read(pq), read(old)];
    if (refused) {
      assert.equal(ours.code, "DTA_INVALID", `${v}: ${ours}`);
      assert.ok(ours instanceof RangeError && theirs instanceof RangeError, `${v}: ${ours}`);
      assert.match(ours.message, new RegExp(`the value ${refused} in row 1 has more than 15 significant digits`));
      assert.equal(theirs.code, "DTA_INVALID");
    } else {
      assert.equal(ours, Number(v) / 10 ** scale, `${v}`);
      assert.equal(ours, theirs, `${v}`);
    }
  }
});

test("an empty row group whose codec is not read does not stop a read of the rows around it", () => {
  // Row groups of 1, 0 and 1 rows, the empty one LZO: a read of rows 0 to 1
  // counted it as reached and refused, while each row alone read.
  const b = parquet({ rows: 1, groups: 3, rowsOf: (g) => (g === 1 ? 0 : 1), codecOf: (k) => (k === 1 ? 3 : 0), body: Buffer.from([7, 0, 0, 0]) });
  const r = pq.openParquet(b);
  assert.deepEqual(r.info.rowGroups.map((g) => g.rows), [1, 0, 1]);
  assert.deepEqual(r.readRows(0, 2), [[7], [7]]);
  assert.deepEqual([...r.readColumns([0])[0].values], [7, 7]);
});

test("a BYTE_ARRAY DECIMAL of more bytes than its type takes reads as 1.1.0 reads it, not stopping the reader", () => {
  // 5 and -5 sign-extended to 20 bytes, 7 in 1: arrow-rs panicked on more
  // than 16 bytes for DECIMAL(10, 0), and the reader stopped for good.
  const ba = (b) => Buffer.concat([Buffer.from(Uint32Array.of(b.length).buffer), b]);
  const five = Buffer.alloc(20);
  five[19] = 5;
  const minusFive = Buffer.alloc(20, 0xff);
  minusFive[19] = 0xfb;
  const file = (...values) => parquet({ rows: values.length, values: values.length, schema: [{ name: "d", type: BYTE_ARRAY, rep: 0, ct: 5, scale: 1, precision: 10 }], type: BYTE_ARRAY, body: Buffer.concat(values.map(ba)) });
  const b = file(five, minusFive, Buffer.from([7]));
  const r = pq.openParquet(b);
  assert.deepEqual([...r.readColumns([0])[0].values], [0.5, -0.5, 0.7]);
  assert.deepEqual([...r.readColumns([0])[0].values], [...old.openParquet(b).readColumns([0])[0].values]);
  assert.deepEqual(r.readRows(2, 1), [[0.7]]);
  // Of no bytes, or more than 32: damaged, as in 1.1.0, and the reader goes on.
  for (const bad of [Buffer.alloc(0), Buffer.alloc(33)]) {
    const r = pq.openParquet(file(Buffer.from([7]), bad));
    const e = thrown(() => r.readColumns([0]));
    assert.equal(e.code, "DTA_CORRUPT");
    assert.match(e.message, new RegExp(`row 2: a DECIMAL value of ${bad.length} bytes; it must take 1 to 32`));
    assert.equal(thrown(() => old.openParquet(file(Buffer.from([7]), bad)).readColumns([0])).message, e.message);
    assert.deepEqual(r.readRows(0, 1), [[0.7]]);
  }
});

test("a repeated BYTE_ARRAY DECIMAL keeps its type, so the columns beside it read", () => {
  // JSON beside it has the footer read again with annotations dropped; the
  // repeated DECIMAL's went too, and arrow-rs refused every column.
  const schema = [
    { name: "r", type: BYTE_ARRAY, rep: 2, ct: 5, scale: 1, precision: 5 },
    { name: "j", type: BYTE_ARRAY, rep: 0, ct: 19 },
    { name: "x", type: INT32, rep: 0 },
  ];
  const r = pq.openParquet(parquet({ rows: 1, schema, body: Buffer.from([7, 0, 0, 0]) }));
  assert.equal(r.variables[0].role, "nested");
  assert.deepEqual(r.readRows(0, 1, [2]), [[7]]);
});

test("a negative row count is refused", () => {
  assert.equal(thrown(() => pq.openParquet(parquet({ rows: -5, body: Buffer.alloc(4) }))).code, "DTA_CORRUPT");
});

test("a whole read of rows a footer only claims stops at the first call, not out of heap", async () => {
  // 300 row groups of 2^31 - 1 rows, 4 bytes of page each (20 KB): planning
  // every call before the first took 2.5 million objects, and V8 ended the
  // process. In a child with a small heap, so that a planner that does
  // fills its heap and not this one's.
  const { spawnSync } = await import("node:child_process");
  const craft = new URL("./craft.mjs", import.meta.url).href;
  const index = new URL("../dist/index.js", import.meta.url).href;
  const script = `
    const { parquet } = await import(${JSON.stringify(craft)});
    const { default: pq } = await import(${JSON.stringify(index)});
    const r = pq.openParquet(parquet({ rows: 2 ** 31 - 1, groups: 300, body: Buffer.alloc(4), values: 1 }));
    try { r.readColumns([0]); } catch (e) { console.log(e.code); }`;
  const run = spawnSync(process.execPath, ["--max-old-space-size=64", "--input-type=module", "-e", script], { timeout: 60000, encoding: "utf8" });
  assert.equal(run.status, 0, run.stderr.slice(0, 500));
  // Where the system will not reserve the output arrays (Linux refuses
  // terabytes), the read stops before planning, with DTA_TOO_LARGE.
  assert.match(run.stdout.trim(), /^DTA_(CORRUPT|TOO_LARGE)$/);
});

test("a V2 page whose num_rows is not its num_values is refused, not read one way whole and another in a window", () => {
  // Two V2 pages of 10 values, each saying it holds 5 rows. Skipping went by
  // num_rows and reading by num_values: a whole read gave rows 5 to 14 as
  // 105 to 109, 200 to 204, and a window of them 200 to 209.
  const ints = (a) => Buffer.from(Int32Array.from(a).buffer);
  const v2 = (t, values, rows) => t.struct(8, (t) => t.i32(1, values).i32(2, 0).i32(3, rows).i32(4, 0).i32(5, 0).i32(6, 0).head(7, 2));
  const file = (rows) => {
    const second = ints(Array.from({ length: 10 }, (_, i) => 200 + i));
    const head = new Thrift().i32(1, 3).i32(2, second.length).i32(3, second.length);
    v2(head, 10, rows);
    return parquet({ rows: 20, body: ints(Array.from({ length: 10 }, (_, i) => 100 + i)), typeWire: 6, header: (t) => v2(t, 10, rows), after: Buffer.concat([head.end(), second]) });
  };
  const bad = pq.openParquet(file(5));
  for (const read of [() => bad.readColumns([0]), () => bad.readColumns([0], { start: 5, count: 10 }), () => bad.readRowsAt([5, 14])]) {
    assert.equal(thrown(read).code, "DTA_CORRUPT");
  }
  const good = pq.openParquet(file(10));
  const whole = [...good.readColumns([0])[0].values];
  assert.deepEqual(whole.slice(5, 15), [105, 106, 107, 108, 109, 200, 201, 202, 203, 204]);
  assert.deepEqual([...good.readColumns([0], { start: 5, count: 10 })[0].values], whole.slice(5, 15));
  assert.deepEqual(good.readRowsAt([5, 14]).map((row) => row[0]), [105, 204]);
});

test("a dictionary page after a data page is refused, not read one way whole and another in a window", () => {
  // Dictionary {a, b}, a data page, dictionary {x, y}, a data page: a whole
  // read gave x, y for rows 8 to 15 and a window of them gave a, b.
  const dictionary = (words) => {
    const body = Buffer.concat(words.map((w) => Buffer.concat([Buffer.from([w.length, 0, 0, 0]), Buffer.from(w)])));
    const h = new Thrift().i32(1, 2).i32(2, body.length).i32(3, body.length);
    h.struct(7, (t) => t.i32(1, words.length).i32(2, 0));
    return Buffer.concat([h.end(), body]);
  };
  const indices = Buffer.from([1, 3, 0b10101010]); // bit width 1, eight values 0, 1, 0, 1...
  const data = () => {
    const h = new Thrift().i32(1, 0).i32(2, indices.length).i32(3, indices.length);
    h.struct(5, (t) => t.i32(1, 8).i32(2, 8).i32(3, 3).i32(4, 3));
    return Buffer.concat([h.end(), indices]);
  };
  const ab = Buffer.from([1, 0, 0, 0, 0x61, 1, 0, 0, 0, 0x62]);
  const s = [{ name: "s", type: BYTE_ARRAY, rep: 0, ct: 0 }];
  const r = pq.openParquet(parquet({ rows: 16, schema: s, dictionary: true, values: 2, body: ab, after: Buffer.concat([data(), dictionary(["x", "y"]), data()]) }));
  for (const range of [undefined, { start: 8, count: 8 }]) {
    assert.equal(thrown(() => r.readColumns([0], range)).code, "DTA_CORRUPT");
  }
  // One dictionary, first, still reads.
  const one = pq.openParquet(parquet({ rows: 16, schema: s, dictionary: true, values: 2, body: ab, after: Buffer.concat([data(), data()]) }));
  assert.deepEqual(one.readColumns([0], { start: 8, count: 8 })[0].values, ["a", "b", "a", "b", "a", "b", "a", "b"]);
});

test("an empty column chunk inside another does not hide that one's pages from the header checks", () => {
  // y's chunk is empty and starts inside x's: x's second page, a V2 page
  // of 10 values saying it holds 5 rows, was looked up as y's and passed.
  const ints = (a) => Buffer.from(Int32Array.from(a).buffer);
  const v2 = (t, values, rows) => t.struct(8, (t) => t.i32(1, values).i32(2, 0).i32(3, rows).i32(4, 0).i32(5, 0).i32(6, 0).head(7, 2));
  const second = ints(Array.from({ length: 10 }, (_, i) => 200 + i));
  const head = new Thrift().i32(1, 3).i32(2, second.length).i32(3, second.length);
  v2(head, 10, 5);
  const schema = [
    { name: "x", type: INT32, rep: 0 },
    { name: "y", type: INT32, rep: 0 },
  ];
  const f = parquet({ rows: 20, schema, body: ints(Array.from({ length: 10 }, (_, i) => 100 + i)), typeWire: 6, header: (t) => v2(t, 10, 10), after: Buffer.concat([head.end(), second]), chunk: (k) => (k === 1 ? { start: 5, size: 0 } : undefined) });
  const r = pq.openParquet(f);
  for (const range of [undefined, { start: 5, count: 10 }]) assert.equal(thrown(() => r.readColumns([0], range)).code, "DTA_CORRUPT");
});

test("page headers longer than the window are checked without reading them again whole", () => {
  // 300 pages, each header holding 70 KB that arrow-rs skips. Checking each
  // header read 256 KiB of the file for it: 7 times the file for a whole
  // read and a window, and a 119 MB file of such pages was DTA_TOO_LARGE.
  const n = 300;
  const pad = Buffer.alloc(70_000, 120);
  const page = (v) => {
    const h = new Thrift().i32(1, 0).i32(2, 4).i32(3, 4);
    h.struct(5, (t) => t.i32(1, 1).i32(2, 0).i32(3, 3).i32(4, 3)).binary(20, pad);
    return Buffer.concat([h.end(), Buffer.from(Int32Array.of(v).buffer)]);
  };
  const b = parquet({ rows: n, values: 1, body: Buffer.alloc(4), header: (t) => t.binary(20, pad), after: Buffer.concat(Array.from({ length: n - 1 }, (_, i) => page(i + 1))) });
  let read = 0;
  const r = new pq.ParquetReader((into, at) => {
    into.set(b.subarray(at, at + into.length));
    read += into.length;
  }, b.length);
  read = 0;
  assert.deepEqual(r.readRows(n - 1, 1), [[n - 1]]);
  assert.ok(read < 1.25 * b.length, `${read} bytes read of a file of ${b.length}`);
  assert.deepEqual([...r.readColumns([0])[0].values.slice(-2)], [n - 2, n - 1]);
});

test("a read of more rows than JavaScript can hold is DTA_TOO_LARGE, not a bare RangeError", () => {
  // Text columns come back in an Array, which holds at most 2^32 - 1.
  const r = pq.openParquet(parquet({ rows: 2 ** 31 - 1, groups: 3, body: Buffer.alloc(4), values: 1, schema: [{ name: "s", type: BYTE_ARRAY, rep: 0 }] }));
  assert.equal(thrown(() => r.readColumns([0])).code, "DTA_TOO_LARGE");
});

test("mending a footer stops when it has decoded as much as it may", () => {
  // 64 names, each on 64 INT32 columns annotated UUID: mending them took
  // 4 s (19 s with 20,000 more columns), reading the footer 4,600 times.
  const leaves = [];
  for (let n = 0; n < 64; n++) for (let c = 0; c < 64; c++) leaves.push({ name: `n${n}`, type: INT32, rep: 1, uuid: true });
  const t = performance.now();
  const e = thrown(() => pq.openParquet(parquet({ schema: leaves, rowGroup: false, body: Buffer.alloc(0) })));
  assert.equal(e.code, "DTA_CORRUPT");
  assert.match(e.message, /Uuid/);
  assert.ok(performance.now() - t < 1500, `${performance.now() - t} ms`);
});

test("a statistic of megabytes is read in proportion to its size", () => {
  // Each byte as a two-character string: 7 s and 3 GB for 30 MiB.
  const stat = Buffer.alloc(30 * MiB, 0x41);
  const b = parquet({ rows: 1, schema: [{ name: "b", type: BYTE_ARRAY, rep: 0 }], body: Buffer.from([1, 0, 0, 0, 0x61]), chunkMeta: (t) => t.struct(12, (t) => t.binary(5, stat).binary(6, stat)) });
  const t = performance.now();
  const min = pq.openParquet(b).variables[0].chunks[0].min;
  assert.ok(performance.now() - t < 3000, `${performance.now() - t} ms`);
  assert.ok(min instanceof Uint8Array && Object.getPrototypeOf(min) === Uint8Array.prototype);
  assert.ok(Buffer.from(min).equals(stat));
});

test("a throw inside a call to the module stops the reader", () => {
  // JavaScript's stack running out inside the module leaves it part way through.
  const r = pq.openParquet(parquet({ rows: 2, body: TWO }));
  assert.throws(() => r.core.call(() => {
    throw new RangeError("Maximum call stack size exceeded");
  }), RangeError);
  const e = thrown(() => r.readColumns([0]));
  assert.equal(e.code, "DTA_CORRUPT");
  assert.match(e.message, /stopped earlier: Maximum call stack/);
});

test("files that compress well read with room to spare in the work a read may do", () => {
  // Written by 1.1.0: constants, long text that zstd shrinks 100 times,
  // unique text. Windows and whole columns, each call well within its allowance.
  const n = 200000;
  const base = "lorem ipsum dolor sit amet ".repeat(10);
  const variables = [
    { name: "zero", type: "double", values: new Float64Array(n) },
    { name: "seq", type: "long", values: Float64Array.from({ length: n }, (_, i) => i) },
    { name: "long", type: "string", values: Array.from({ length: n }, (_, i) => base + i) },
    { name: "uniq", type: "string", values: Array.from({ length: n }, (_, i) => (i * 2654435761).toString(36).repeat(4)) },
  ];
  for (const compression of ["zstd", "gzip", "snappy"]) {
    const r = pq.openParquet(old.writeParquet({ variables }, { compression }));
    let worst = 0;
    const proto = Object.getPrototypeOf(r.core);
    const readEnd = proto.readEnd;
    proto.readEnd = function () {
      worst = Math.max(worst, this.exports.pq_work(0) / this.exports.pq_work(1));
      return readEnd.call(this);
    };
    try {
      for (let s = 0; s < n; s += 9973) r.readColumns([0, 1, 2, 3], { start: s, count: Math.min(2048, n - s) });
      r.readRowsAt(Array.from({ length: 2000 }, (_, i) => (i * 7919) % n), [0, 1, 2, 3]);
      for (const k of [0, 1, 2, 3]) r.readColumns([k]);
    } finally {
      proto.readEnd = readEnd;
    }
    assert.ok(worst < 0.5, `${compression}: ${worst} of the allowance`);
  }
});

test("a footer length the file does not hold grows no memory", () => {
  // The module grows its memory ahead of decoding a footer it holds.
  const b = Buffer.concat([Buffer.from("PAR1"), Buffer.from([0xf0, 0xff, 0xff, 0xff]), Buffer.from("PAR1")]);
  let r;
  const e = thrown(() => {
    r = new pq.ParquetReader((into, at) => into.set(b.subarray(at, at + into.length)), b.length);
  });
  assert.equal(e.code, "DTA_CORRUPT");
  // The reader is not returned; its memory, as the open left it, is reached through a spy.
  const proto = Object.getPrototypeOf(pq.openParquet(parquet({ rows: 2, body: TWO })).core);
  const call = proto.call;
  let grown = 0;
  proto.call = function (...args) {
    try {
      return call.apply(this, args);
    } finally {
      grown = Math.max(grown, this.exports.memory.buffer.byteLength);
    }
  };
  // Nor a file that does not end in PAR1, whatever its last bytes say.
  const other = Buffer.alloc(8 * MiB);
  other.writeUInt32LE(8 * MiB - 16, 8 * MiB - 8);
  try {
    thrown(() => pq.openParquet(b));
    thrown(() => pq.openParquet(other));
  } finally {
    proto.call = call;
  }
  assert.ok(grown < 16 * MiB, `${grown / MiB} MiB`);
});

test("a footer that gives a field twice is refused, not read as one reader or another reads it", () => {
  // Two schema lists, of an INT32 and of a FLOAT: arrow-rs took the first,
  // pyarrow the last, so the one file read as different columns in each.
  const schema = (type) => (t) =>
    t.list(2, 12, [{ name: "schema", n: 1 }, { name: "x", type, rep: 0 }], (t, e) =>
      t.inner((t) => {
        if (e.type !== undefined) t.i32(1, e.type).i32(3, e.rep);
        t.binary(4, e.name);
        if (e.n !== undefined) t.i32(5, e.n);
      }),
    );
  const e = thrown(() => pq.openParquet(parquet({ rows: 2, body: TWO, footer: schema(4) })));
  assert.equal(e.code, "DTA_CORRUPT");
  assert.match(e.message, /gives field 2 of a struct twice/);
  // And a column chunk's field given twice.
  assert.equal(thrown(() => pq.openParquet(parquet({ rows: 2, body: TWO, chunkMeta: (t) => t.i64(5, 3) }))).code, "DTA_CORRUPT");
  // And a field given twice after structs nested as deep as arrow-rs skips
  // (64 from an unknown field, here inside a column chunk).
  const deep = (t, n) => (n ? t.struct(1, (t) => deep(t, n - 1)) : t);
  const nested = (t) => t.struct(100, (t) => deep(t, 60));
  pq.openParquet(parquet({ rows: 2, body: TWO, chunkMeta: nested }));
  assert.match(thrown(() => pq.openParquet(parquet({ rows: 2, body: TWO, chunkMeta: nested, footer: (t) => t.i64(3, 2) }))).message, /gives field 3 of a struct twice/);
  // A read of the footer that fails once is an error, not a footer left unchecked.
  const b = parquet({ rows: 2, body: TWO, footer: (t) => t.i64(3, 2) });
  const footerAt = b.length - 8 - b.readUInt32LE(b.length - 8);
  let failed = false;
  const once = (into, at) => {
    if (at === footerAt && !failed) {
      failed = true;
      // Nothing to show for it, even: the module took that as no error.
      throw undefined;
    }
    into.set(b.subarray(at, at + into.length));
  };
  assert.equal(thrown(() => new pq.ParquetReader(once, b.length)).code, "DTA_IO");
});

test("a repeated INT96 field does not stop a read of another INT96 column", () => {
  // Reading INT96 columns again in seconds gave the list a timestamp's type too.
  const stamp = Buffer.alloc(12);
  stamp.writeUInt32LE(100, 0);
  stamp.writeUInt32LE(2440588, 8);
  const columns = [
    { name: "stamp", rep: 0, page: dataPage(1, stamp) },
    { name: "list", rep: 2, page: dataPage(1, Buffer.concat([levels([[1, 0]]), levels([[1, 1]]), stamp])) },
  ];
  let at = 4;
  for (const c of columns) [c.at, at] = [at, at + c.page.length];
  const footer = new Thrift()
    .i32(1, 1)
    .list(2, 12, [null, ...columns], (t, c) => t.inner((t) => (c ? t.i32(1, 3).i32(3, c.rep).binary(4, c.name) : t.binary(4, "schema").i32(5, 2))))
    .i64(3, 1)
    .list(4, 12, [0], (t) =>
      t.inner((t) =>
        t
          .list(1, 12, columns, (t, c) =>
            t.inner((t) =>
              t.i64(2, c.at).struct(3, (t) => {
                t.i32(1, 3).list(2, 5, [0, 3], (t, v) => t.zigzag(v)).list(3, 8, [c.name], (t, v) => t.bytes(v));
                t.i32(4, 0).i64(5, 1).i64(6, c.page.length).i64(7, c.page.length).i64(9, c.at);
              }),
            ),
          )
          .i64(2, at - 4)
          .i64(3, 1),
      ),
    )
    .end();
  const length = Buffer.alloc(4);
  length.writeUInt32LE(footer.length);
  const b = Buffer.concat([Buffer.from("PAR1"), ...columns.map((c) => c.page), footer, length, Buffer.from("PAR1")]);
  const [mine] = pq.openParquet(b).readColumns(["stamp"]);
  assert.deepEqual([...mine.values], [100n]);
  assert.deepEqual([...mine.values], [...old.openParquet(b).readColumns(["stamp"])[0].values]);
});

test("a column chunk whose bytes are in another file is refused, not read from this one", () => {
  // `file_path` names the file a chunk is in (a dataset's `_metadata` file
  // has it): read here, its offsets would give this file's bytes.
  const eleven = Buffer.from([11, 0, 0, 0]);
  assert.deepEqual(pq.openParquet(parquet({ rows: 1, body: eleven, filePath: "" })).readRows(0, 1), [[11]]);
  const e = thrown(() => pq.openParquet(parquet({ rows: 1, body: eleven, filePath: "part.parquet" })));
  // 1.1.0's code for such a chunk.
  assert.equal(e.code, "DTA_CORRUPT", e.message);
  assert.match(e.message, /another file, "part\.parquet"/);
});

test("rows read with no columns, past 2^32 rows, are empty rows", () => {
  // Four row groups of 2^30 rows, each a page of nulls: asked for no
  // columns, arrow-rs failed to skip to the last group's rows (it counted
  // the groups' rows in 32 bits).
  const n = 2 ** 30;
  const b = parquet({ rows: n, groups: 4, schema: [{ name: "x", type: INT32, rep: 1 }], body: levels([[n, 0]]) });
  const rows = [n - 1, 2 * n - 1, 3 * n - 1, 4 * n - 1];
  assert.deepEqual(pq.openParquet(b).readRowsAt(rows, []), [[], [], [], []]);
  assert.deepEqual(pq.openParquet(b).readColumns([], { start: 4 * n - 2, count: 2 }), []);
  assert.equal(pq.openParquet(b).readRowsAt(rows, [0]).length, 4);
});

test("a codec the reader lacks is named only for the row groups a read reaches, and found quickly", () => {
  const LZO = 3;
  const two = Buffer.from([7, 0, 0, 0, 7, 0, 0, 0]);
  // Three row groups of two rows; the middle one LZO.
  const b = parquet({ rows: 2, groups: 3, body: two, codecOf: (k) => (k === 1 ? LZO : 0) });
  const r = pq.openParquet(b);
  assert.deepEqual(r.readRowsAt([5, 0, 1, 4], [0]), [[7], [7], [7], [7]]);
  assert.deepEqual([...r.readColumns([0], { start: 4, count: 2 })[0].values], [7, 7]);
  assert.deepEqual(r.readColumns([0], { start: 3, count: 0 })[0].values.length, 0);
  for (const f of [() => r.readRowsAt([0, 3], [0]), () => r.readRows(1, 2, [0]), () => r.readColumns([0])]) {
    const e = thrown(f);
    assert.equal(e.code, "DTA_INVALID", e.message);
    assert.match(e.message, /lzo compression is not supported/);
  }
  // Each of 200,000 LZO row groups against each of 10,000 rows took 5 seconds.
  const many = pq.openParquet(parquet({ rows: 1, groups: 200_000, codec: LZO, body: Buffer.alloc(4) }));
  const rows = Array.from({ length: 10_000 }, (_, i) => 180_000 + 2 * i);
  const t = performance.now();
  assert.equal(thrown(() => many.readRowsAt(rows, [0])).code, "DTA_INVALID");
  assert.ok(performance.now() - t < 1000, `${performance.now() - t} ms`);
});
