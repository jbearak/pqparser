// What pqparser accepts and refuses: options, closed readers, rows and
// variables out of range, nested columns, and text that is not UTF-8.
import assert from "node:assert/strict";
import { test } from "node:test";
import { join } from "node:path";
import { parquet } from "./craft.mjs";
import { FIXTURES, OPTIONS, bytesOf, old, plain, pq, pqNode } from "./helpers.mjs";

const bytes = bytesOf(join(FIXTURES, "compat/pyarrow_nested.parquet"));
const code = (c) => (e) => e.code === c;

test("options: table-viewer's are accepted; nested \"skip\" and bad values are refused", () => {
  pq.openParquet(bytes, OPTIONS).close();
  pq.openParquet(bytes).close();
  assert.throws(() => pq.openParquet(bytes, { nested: "skip" }), (e) => e.code === "DTA_INVALID" && /nested must be "error"/.test(e.message));
  assert.throws(() => pq.openParquet(bytes, { int64: "text" }), code("DTA_INVALID"));
  assert.throws(() => pq.openParquet(bytes, { pageCacheBytes: -1 }), code("DTA_INVALID"));
});

test("a length that is not a whole number of bytes is refused before any read", () => {
  // A length of n + 0.5 had the footer read at offset n - 7.5.
  for (const length of [bytes.length + 0.5, -1, NaN, Infinity, 2 ** 53]) {
    const offsets = [];
    const read = (into, at) => {
      offsets.push(at);
      into.set(bytes.subarray(at, at + into.length));
    };
    assert.throws(() => new pq.ParquetReader(read, length), (e) => e.code === "DTA_INVALID" && e instanceof RangeError, `${length}`);
    assert.deepEqual(offsets, [], `${length}`);
  }
});

test("errors carry 1.1.0's codes and classes", () => {
  const a = pq.openParquet(bytes, OPTIONS);
  const b = old.openParquet(bytes, OPTIONS);
  const same = (f) => {
    let want;
    try {
      f(b);
    } catch (e) {
      want = e;
    }
    assert.ok(want, "1.1.0 throws");
    assert.throws(() => f(a), (e) => e.code === want.code && e.constructor === want.constructor && (e.message === want.message || e.code !== "DTA_OUT_OF_RANGE"));
  };
  same((r) => r.readColumns([null])); // before any name, so before the names are mapped
  same((r) => r.readColumns([99]));
  same((r) => r.readColumns(["no such column"]));
  same((r) => r.readColumns([0], { start: -1 }));
  same((r) => r.readColumns([0], { start: 0, count: r.info.nobs + 1 }));
  same((r) => r.readRowsAt([r.info.nobs]));
  same((r) => r.readRows(0, 1)); // every column, nested among them
  same((r) => r.readColumns([r.variables.findIndex((v) => v.role === "nested")]));
  for (const r of [a, b]) r.close();
  same((r) => r.readColumns([0]));
  same((r) => r.valueLabels("x"));
});

// test/fixtures/not_utf8.parquet, written by pyarrow 26.0.1 from
// `a = pa.array(vals, pa.binary()).view(pa.string())` as columns "plain",
// "coded" (`use_dictionary=["coded"]`) and "json"
// (`pa.ExtensionArray.from_storage(pa.json_(), a)`), with vals
// [b"ok", b"caf\xe9", None, b"ends \xe2\x82", b"\xac starts", b"caf\xe9", b"\xff\xfe"].
// 1.1.0 refuses the file's reads.
test("text that is not UTF-8 reads with each bad byte replaced, value by value", () => {
  const bytes = bytesOf(join(FIXTURES, "not_utf8.parquet"));
  const want = ["ok", "caf\ufffd", "", "ends \ufffd", "\ufffd starts", "caf\ufffd", "\ufffd\ufffd"];
  // JSON, which arrow-rs does not check, read first and alone.
  const json = pq.openParquet(bytes, OPTIONS);
  assert.deepEqual(json.readColumns(["json"])[0].values, want);
  json.close();
  const r = pq.openParquet(bytes, OPTIONS);
  for (const c of r.readColumns([0, 1, 2])) {
    assert.deepEqual(c.values, want);
    assert.deepEqual([...c.missing], [0, 0, 1, 0, 0, 0, 0]);
  }
  assert.deepEqual(r.readRowsAt([6, 1], [1, 0]), [[want[6], want[6]], [want[1], want[1]]]);
  r.close();
});

// test/fixtures/odd/null_text_and_wide_decimal.parquet, written by
// arrow-rs's SerializedFileWriter from `optional binary u (UNKNOWN)` (3
// nulls) and `required fixed_len_byte_array(17) d (DECIMAL(15, 2))` (12.34,
// -0.05, 999999999999.99). pyarrow refuses a DECIMAL in 17 bytes.
test("a BYTE_ARRAY of nulls only, and a DECIMAL of 15 digits in 17 bytes, read as 1.1.0 reads them", () => {
  const bytes = bytesOf(join(FIXTURES, "odd/null_text_and_wide_decimal.parquet"));
  const r = pq.openParquet(bytes, OPTIONS);
  const [u, d] = r.readColumns([0, 1]);
  assert.deepEqual([...u.missing], [1, 1, 1]);
  assert.deepEqual([...d.values], [12.34, -0.05, 999999999999.99]);
  const b = old.openParquet(bytes, OPTIONS);
  assert.deepEqual(plain(r.readColumns([0, 1])), plain(b.readColumns([0, 1])));
});

test("scattered rows read without decoding the rows between them", () => {
  // 16 columns of 130,000 doubles; 2,048 rows 60 apart. Decoding every row
  // between them (arrow-rs's mask) grew the module's memory by about 50 MB.
  const n = 130_000;
  const bytes = old.writeParquet({
    variables: Array.from({ length: 16 }, (_, k) => ({ name: `d${k}`, type: "double", values: Float64Array.from({ length: n }, (_, i) => i * 7 + k) })),
  });
  const r = pq.openParquet(bytes, OPTIONS);
  const memory = () => r.core.exports.memory.buffer.byteLength;
  const before = memory();
  const rows = Array.from({ length: 2048 }, (_, i) => i * 60 + (i % 3));
  const got = r.readRowsAt(rows);
  assert.deepEqual(got.map((row) => row[5]), rows.map((i) => i * 7 + 5));
  assert.ok(memory() - before < 24 << 20, `the module grew by ${(memory() - before) >> 20} MB`);
  r.close();
});

test("a categorical's levels read the same on every read, whatever a caller does to those it was given", () => {
  // The level-to-code map is made once per column and kept; each read still
  // gives the caller its own copy of the levels.
  const bytes = old.writeParquet({ variables: [{ name: "c", type: "categorical", levels: ["a", "b", "c"], values: [2, 0, null, 1] }] });
  const r = pq.openParquet(bytes, OPTIONS);
  assert.deepEqual(r.variables[0].categorical, { levels: ["a", "b", "c"], ordered: false });
  // Before, a caller's change to the levels it was given made reads throw DTA_INVALID.
  r.variables[0].categorical.levels.shift();
  const first = r.readColumns([0])[0];
  assert.deepEqual([[...first.codes], first.values, [...first.missing]], [[2, 0, 0, 1], ["a", "b", "c"], [0, 0, 1, 0]]);
  first.values.reverse();
  const again = r.readColumns([0], { start: 1, count: 3 })[0];
  assert.deepEqual([[...again.codes], again.values], [[0, 0, 1], ["a", "b", "c"]]);
  assert.deepEqual(r.readRows(0, 4).map((row) => row[0]?.missing ?? row[0]), ["c", "a", ".", "b"]);
  r.close();
});

test("an ARROW:schema in Arrow's legacy framing gives its time zone, as pyarrow reads it", () => {
  // The schema message as dta-parser 1.1.0 writes it (continuation marker,
  // length, message), then with only the length, as pyarrow writes with
  // use_legacy_format=True.
  const text = Buffer.from(old.writeParquet({ variables: [{ name: "x", type: "timestamp", unit: "us", timeZone: "America/New_York", values: [0] }] })).toString("latin1");
  const ipc = Buffer.from(text.slice(text.indexOf("ARROW:schema")).match(/\/{4}[A-Za-z0-9+/=]+/)[0], "base64");
  assert.deepEqual([...ipc.subarray(0, 4)], [255, 255, 255, 255]);
  const legacy = ipc.subarray(4).toString("base64");
  const r = pq.openParquet(parquet({ rows: 1, body: Buffer.alloc(8), schema: [{ name: "x", type: 2, rep: 0, ct: 10 }], kv: [["ARROW:schema", legacy]] }));
  assert.deepEqual([r.variables[0].type, r.variables[0].timeZone, r.info.warnings], ["timestamp", "America/New_York", []]);
});

test("a file that does not end in PAR1 does not open", () => {
  const bytes = Buffer.from(bytesOf(join(FIXTURES, "compat/pyarrow_default.parquet")));
  bytes.write("BAD!", bytes.length - 4);
  assert.throws(() => pq.openParquet(bytes, OPTIONS), code("DTA_CORRUPT"));
});

test("missing values are dta-parser 2's objects, shared through the realm", () => {
  assert.equal(pq.MISSING, globalThis[Symbol.for("@jbearak/dta-parser/missing/v1")]);
  assert.equal(pq.missingValue(2), pq.MISSING[".a"]);
  assert.ok(pq.isMissing(pq.MISSING[".z"]) && !pq.isMissing(0));
});

test("openParquetFile refuses a named pipe at once, not waiting for a writer", { skip: process.platform === "win32" }, async () => {
  const { execFileSync, spawnSync } = await import("node:child_process");
  const { mkdtempSync, rmSync } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const dir = mkdtempSync(join(tmpdir(), "pqparser-"));
  try {
    const fifo = join(dir, "pipe.parquet");
    execFileSync("mkfifo", [fifo]);
    // In a child, so that a reader that waits does not hang the tests.
    const node = new URL("../dist/node.js", import.meta.url).pathname;
    const script = `try { require(${JSON.stringify(node)}).openParquetFile(${JSON.stringify(fifo)}); } catch (e) { console.log(e.code); }`;
    const run = spawnSync(process.execPath, ["-e", script], { timeout: 10000, encoding: "utf8" });
    assert.equal(run.signal, null, "openParquetFile waited for a writer");
    assert.equal(run.stdout.trim(), "DTA_IO");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a file written over in place after it was opened is DTA_IO, not the new file's values under the old columns", async () => {
  const { chmodSync, closeSync, mkdtempSync, openSync, renameSync, rmSync, writeFileSync } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const dir = mkdtempSync(join(tmpdir(), "pqparser-"));
  try {
    const path = join(dir, "x.parquet");
    const a = old.writeParquet({ variables: [{ name: "a", type: "long", values: [1, 2] }] });
    // The same size, so only the modification time tells.
    const b = old.writeParquet({ variables: [{ name: "b", type: "long", values: [3, 4] }] });
    assert.equal(a.length, b.length);
    // A rename or chmod changes no byte, and reads go on.
    writeFileSync(path, a);
    const kept = pqNode.openParquetFile(path);
    renameSync(path, `${path}.moved`);
    chmodSync(`${path}.moved`, 0o600);
    assert.deepEqual(kept.readRows(0, 2), [[1], [2]]);
    kept.close();
    for (const byFd of [false, true]) {
      writeFileSync(path, a);
      const fd = byFd ? openSync(path, "r") : undefined;
      const r = pqNode.openParquetFile(byFd ? fd : path);
      writeFileSync(path, b);
      // Before, the new file's values were read under the old file's column.
      assert.throws(() => r.readRows(0, 2), (e) => e.code === "DTA_IO" && /changed/.test(e.cause.message));
      r.close();
      if (byFd) closeSync(fd);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a read that fails while opening is DTA_IO, the last one included", () => {
  // Opening reads the last 8 bytes four times, the fourth outside the
  // module; a ReadAt that throws there gave its own error, with no code.
  const bytes = old.writeParquet({ variables: [{ name: "a", type: "long", values: [1, 2] }] });
  const tails = (fail) => {
    let seen = 0;
    return (into, offset) => {
      if (offset === bytes.length - 8 && ++seen === fail) throw new Error("the disk went away");
      into.set(bytes.subarray(offset, offset + into.length));
    };
  };
  for (const fail of [1, 2, 3, 4]) {
    assert.throws(() => new pq.ParquetReader(tails(fail), bytes.length), (e) => e.code === "DTA_IO" && e.cause.message === "the disk went away", `tail read ${fail}`);
  }
  new pq.ParquetReader(tails(5), bytes.length).close();
});
