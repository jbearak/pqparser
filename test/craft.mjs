// Parquet files written byte by byte, for tests that need a footer or a
// page no writer makes: a Thrift compact protocol writer, and a file of
// one row group whose column chunks all point at one page.

/** Thrift compact protocol, written field by field. */
export class Thrift {
  constructor() {
    this.b = [];
    this.last = [0];
  }
  byte(x) {
    this.b.push(x & 255);
    return this;
  }
  varint(v) {
    v = BigInt(v);
    do {
      const x = Number(v & 127n);
      v >>= 7n;
      this.byte(v ? x | 128 : x);
    } while (v);
    return this;
  }
  zigzag(v) {
    v = BigInt(v);
    return this.varint(v >= 0n ? v * 2n : -v * 2n - 1n);
  }
  head(id, type) {
    const d = id - this.last[this.last.length - 1];
    if (d > 0 && d < 16) this.byte((d << 4) | type);
    else this.byte(type).zigzag(id);
    this.last[this.last.length - 1] = id;
    return this;
  }
  i32(id, v) {
    return this.head(id, 5).zigzag(v);
  }
  i64(id, v) {
    return this.head(id, 6).zigzag(v);
  }
  binary(id, s) {
    this.head(id, 8);
    return this.bytes(s);
  }
  bytes(s) {
    const u = Buffer.from(s);
    this.varint(u.length);
    for (const x of u) this.byte(x);
    return this;
  }
  struct(id, f) {
    this.head(id, 12);
    return this.inner(f);
  }
  /** A struct's fields, and its stop. */
  inner(f) {
    this.last.push(0);
    f(this);
    this.last.pop();
    return this.byte(0);
  }
  /** A list header: `n` elements of `type`. */
  listHead(n, type) {
    return n < 15 ? this.byte((n << 4) | type) : this.byte(0xf0 | type).varint(n);
  }
  list(id, type, items, f) {
    this.head(id, 9).listHead(items.length, type);
    for (const it of items) f(this, it);
    return this;
  }
  end() {
    this.byte(0);
    return Buffer.from(this.b);
  }
}

/** Physical types and codecs, as Parquet numbers them. */
export const INT32 = 1;
export const BYTE_ARRAY = 6;
export const SNAPPY = 1;
export const GZIP = 2;
export const BROTLI = 4;

/**
 * A Parquet file: one row group of `rows` rows, each column chunk one page
 * (`body` after a page header), each a copy of the same. Options:
 * - `schema`: the leaves, as { name, type, len (a fixed length), rep (0 required, 1 optional),
 *   ct (converted type), scale, precision, uuid };
 *   default one REQUIRED INT32 `x`;
 * - `type`: every chunk's physical type; `codec`, or `codecOf(k)` the `k`th chunk's;
 * - `dictionary`: the page is a dictionary page of `values` values;
 * - `uncompressed`, `values`: the page header's sizes and value count;
 *   `chunkUncompressed`: each chunk's uncompressed size (default its bytes);
 * - `header(t)`: more page header fields; `footer(t)`: more footer fields;
 *   `chunkMeta(t)`: more fields of each chunk's ColumnMetaData (after field 11);
 * - `kv`: key-value metadata; `rowGroup`: false for none; `groups`: how many
 *   row groups, each of `rows` rows (default 1), or `rowsOf(g)` the `g`th's;
 * - `shared`: every chunk of every row group points at one page;
 * - `offsetIndex`: bytes put after the pages, each chunk's offset index;
 *   `pageIndex`: each chunk an offset index of its page; `pad`: bytes after the pages;
 * - `after`: more pages (headers and bodies) after the first, in the chunk;
 * - `chunk(k)`: the `k`th chunk's `start` and `size`, where given;
 * - `filePath`: each chunk's `file_path`, the file its bytes are in.
 */
export function parquet(o) {
  const leaves = o.schema ?? [{ name: "x", type: INT32, rep: 0 }];
  const rows = o.rows ?? 1;
  const rowsOf = (g) => o.rowsOf?.(g) ?? rows;
  // `typeWire`: the page type's varint as written, not ZigZag-encoded.
  const header = (o.typeWire === undefined ? new Thrift().i32(1, o.dictionary ? 2 : 0) : new Thrift().head(1, 5).varint(o.typeWire))
    .i32(2, o.uncompressed ?? o.body.length)
    .i32(3, o.body.length);
  if (o.dictionary) header.struct(7, (t) => t.i32(1, o.values ?? rows).i32(2, 0));
  else header.struct(5, (t) => t.i32(1, o.values ?? rows).i32(2, 0).i32(3, 3).i32(4, 3));
  o.header?.(header);
  const page = Buffer.concat([header.end(), o.body, o.after ?? Buffer.alloc(0)]);
  const groups = o.rowGroup === false ? 0 : (o.groups ?? 1);
  const chunks = o.shared ? 1 : groups * leaves.length;
  const at = (k) => 4 + (o.shared ? 0 : k * page.length);
  const pad = o.pad ?? Buffer.alloc(0);
  // The offset indexes: one per chunk, of its page, or the bytes given, shared.
  const indexAt = 4 + chunks * page.length + pad.length;
  const indexes = o.pageIndex
    ? Array.from({ length: groups * leaves.length }, (_, k) => new Thrift().list(1, 12, [0], (t) => t.inner((t) => t.i64(1, at(k)).i32(2, page.length).i64(3, 0))).end())
    : o.offsetIndex
      ? [o.offsetIndex]
      : [];
  const indexOf = (k) => (o.pageIndex ? [indexAt + indexes[0].length * k, indexes[k].length] : [indexAt, indexes[0].length]);
  let k = 0;
  const footer = new Thrift()
    .i32(1, 1)
    .list(2, 12, [{ name: "schema", n: leaves.length }, ...leaves], (t, e) =>
      t.inner((t) => {
        if (e.type !== undefined) t.i32(1, e.type);
        if (e.len !== undefined) t.i32(2, e.len);
        if (e.rep !== undefined) t.i32(3, e.rep);
        t.binary(4, e.name);
        if (e.n !== undefined) t.i32(5, e.n);
        if (e.ct !== undefined) t.i32(6, e.ct);
        if (e.scale !== undefined) t.i32(7, e.scale);
        if (e.precision !== undefined) t.i32(8, e.precision);
        if (e.uuid) t.struct(10, (t) => t.struct(14, () => {}));
      }),
    )
    .i64(3, Array.from({ length: o.groups ?? 1 }, (_, g) => rowsOf(g)).reduce((a, b) => a + b, 0))
    .list(4, 12, Array.from({ length: groups }, (_, g) => g), (t, g) =>
      t.inner((t) => {
        t.list(1, 12, leaves, (t, leaf) =>
          t.inner((t) => {
            const start = o.chunk?.(k)?.start ?? at(k);
            const size = o.chunk?.(k)?.size ?? page.length;
            if (o.filePath !== undefined) t.binary(1, o.filePath);
            t.i64(2, start).struct(3, (t) => {
              t.i32(1, o.type ?? leaf.type ?? INT32);
              t.list(2, 5, [0, 3], (t, e) => t.zigzag(e));
              t.list(3, 8, [leaf.name], (t, s) => t.bytes(s));
              t.i32(4, o.codecOf?.(k) ?? o.codec ?? 0).i64(5, rowsOf(g)).i64(6, o.chunkUncompressed ?? page.length).i64(7, size);
              t.i64(9, start);
              if (o.dictionary) t.i64(11, start);
              o.chunkMeta?.(t);
            });
            if (indexes.length) t.i64(4, indexOf(k)[0]).i32(5, indexOf(k)[1]);
            k++;
          }),
        );
        t.i64(2, page.length).i64(3, rowsOf(g));
      }),
    );
  if (o.kv) footer.list(5, 12, o.kv, (t, [k, v]) => t.inner((t) => t.binary(1, k).binary(2, v)));
  o.footer?.(footer);
  const meta = footer.end();
  const length = Buffer.alloc(4);
  length.writeUInt32LE(meta.length);
  const pages = Array.from({ length: chunks }, () => page);
  return Buffer.concat([Buffer.from("PAR1"), ...pages, pad, ...indexes, meta, length, Buffer.from("PAR1")]);
}

/** A field `id` holding a list of `k` lists, each claiming `n` booleans that are not there. */
export function boolLists(t, id, k, n) {
  t.head(id, 9).listHead(k, 9);
  for (let i = 0; i < k; i++) t.listHead(n, 1);
}

/**
 * A field `id` holding a list of booleans whose bytes are themselves `k`
 * fields, each a list claiming `n` booleans: a reader that reads a byte a
 * boolean sees the first list; arrow-rs, which reads none, sees all of them.
 */
export function hiddenBoolLists(t, id, k, n) {
  const inner = new Thrift();
  for (let i = 0; i < k; i++) inner.byte(0x19).listHead(n, 1);
  t.head(id, 9).listHead(inner.b.length, 1);
  for (const x of inner.b) t.byte(x);
}

/** A data page v1 (PLAIN values, RLE levels) of `values` values: its header, then `body`. */
export function dataPage(values, body, uncompressed = body.length) {
  const header = new Thrift().i32(1, 0).i32(2, uncompressed).i32(3, body.length);
  header.struct(5, (t) => t.i32(1, values).i32(2, 0).i32(3, 3).i32(4, 3));
  return Buffer.concat([header.end(), body]);
}

/** Definition levels of a data page v1 (bit width 1): runs of [count, level]. */
export function levels(runs) {
  const t = new Thrift();
  for (const [n, level] of runs) t.varint(BigInt(n) << 1n).byte(level);
  const length = Buffer.alloc(4);
  length.writeUInt32LE(t.b.length);
  return Buffer.concat([length, Buffer.from(t.b)]);
}
