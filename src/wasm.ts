// The wasm module (src/lib.rs): compiled once, instantiated once per
// reader, so a module that stops (a trap) takes only its own reader with it.

import { brotliDecompressSync } from "node:zlib";
import { dtaError } from "./errors";
import type { ReadAt } from "./parquet";

interface Exports {
  memory: WebAssembly.Memory;
  pq_alloc(n: number): number;
  pq_free(p: number, n: number): void;
  pq_result(): number;
  pq_result_len(): number;
  pq_open(len: number): number;
  pq_meta(): number;
  pq_key_value(k: number): number;
  pq_plan(ranges: number, r: number): number;
  pq_read(fields: number, modes: number, n: number, ranges: number, r: number, at: number): number;
  pq_directory(): number;
  pq_read_end(): void;
  pq_refused(): number;
  pq_overworked(): number;
  pq_work(allowed: number): number;
}

let compiled: WebAssembly.Module | undefined;

function wasmModule(): WebAssembly.Module {
  if (!compiled) {
    // Written by scripts/build.mjs: the module, brotli-compressed, in base64.
    const data: string = require("./wasm-data.js");
    compiled = new WebAssembly.Module(brotliDecompressSync(Buffer.from(data, "base64")));
  }
  return compiled;
}

const utf8 = new TextDecoder("utf-8", { ignoreBOM: true });

function overworkedWhy(allowed: number): string {
  return `a read of this file would decompress far more than it reads: more than ${allowed} bytes`;
}

/** One instance of the module, reading one file. */
export class Core {
  private readonly x: Exports;
  /** What `read` threw during the current call (boxed: it may throw `undefined`). */
  private failed?: { cause: unknown };
  /** Why the instance stopped, once it has. */
  private stopped?: string;

  constructor(read: ReadAt) {
    const imports = {
      env: {
        host_read: (ptr: number, len: number, offset: number): number => {
          try {
            read(new Uint8Array(this.x.memory.buffer, ptr >>> 0, len >>> 0), offset);
            return 0;
          } catch (e) {
            this.failed = { cause: e };
            return 1;
          }
        },
      },
    };
    this.x = new WebAssembly.Instance(wasmModule(), imports).exports as unknown as Exports;
  }

  /**
   * Call `f`; -1 is the module's error (its message is the result), a trap
   * stops the instance, and so does any other throw (JavaScript's stack
   * running out inside the module leaves it part way through a call). A
   * `pointer` comes back unsigned (wasm32's pointers reach JavaScript as
   * signed i32s).
   */
  call(f: (x: Exports) => number, pointer = false): number {
    if (this.stopped) throw dtaError("DTA_CORRUPT", `the reader stopped earlier: ${this.stopped}`);
    this.failed = undefined;
    let r: number;
    try {
      r = f(this.x);
    } catch (e) {
      if (!(e instanceof WebAssembly.RuntimeError)) {
        this.stopped = (e instanceof Error ? e.message : String(e)) || "an error was thrown";
        throw e;
      }
      // A panic's message, if the hook left one (see src/lib.rs).
      let why = e.message;
      try {
        const text = this.text();
        if (text.startsWith("panicked at")) why = text.replace(/\s+/g, " ");
      } catch {
        // The memory is as the trap left it.
      }
      // An allocation past the module's budget, or past what a read may
      // do (see src/lib.rs).
      const refused = this.x.pq_refused() >>> 0;
      const overworked = this.x.pq_overworked();
      if (refused) why = `the file needs more memory than it may have here (${refused} bytes more)`;
      else if (overworked) why = overworkedWhy(overworked);
      this.stopped = why;
      throw dtaError(refused || overworked ? "DTA_TOO_LARGE" : "DTA_CORRUPT", `the Parquet reader stopped on this file (${why})`, e);
    }
    // An allocation refused, which the module took as an error.
    const refused = this.x.pq_refused() >>> 0;
    const overworked = this.x.pq_overworked();
    // Set by `host_read` during `f`, which TypeScript does not see.
    const failed = this.failed as { cause: unknown } | undefined;
    if (failed) throw dtaError("DTA_IO", "reading the file failed", failed.cause);
    if (pointer) return r >>> 0;
    // -1: the file is damaged; -2: a column cannot be read as asked; -3:
    // the file is larger than the module reads; -4: a value is beyond what
    // a column read as asked holds (src/lib.rs).
    if (r === -2) throw dtaError("DTA_INVALID", this.text(), undefined, TypeError);
    if (r === -4) throw dtaError("DTA_INVALID", this.text(), undefined, RangeError);
    if (r === -3) throw dtaError("DTA_TOO_LARGE", this.text());
    if (r < 0 && overworked) throw dtaError("DTA_TOO_LARGE", `${this.text()} (${overworkedWhy(overworked)})`);
    if (r < 0) throw dtaError(refused ? "DTA_TOO_LARGE" : "DTA_CORRUPT", this.text());
    return r;
  }

  /** The module's last result as text. */
  text(): string {
    return utf8.decode(this.bytes());
  }

  /** The module's last result as bytes, copied out. */
  bytes(): Uint8Array {
    return this.view(this.x.pq_result() >>> 0, this.x.pq_result_len() >>> 0).slice();
  }

  view(ptr: number, len: number): Uint8Array {
    return new Uint8Array(this.x.memory.buffer, ptr >>> 0, len);
  }

  /** `n` values of type `T` at `ptr`, viewed in place. */
  typed<T>(Kind: { new (b: ArrayBuffer, at: number, n: number): T }, ptr: number, n: number): T {
    return new Kind(this.x.memory.buffer as ArrayBuffer, ptr >>> 0, n);
  }

  /** Copy `bytes` into the module, call `f` with where they are, and free them. */
  with<T>(bytes: Uint8Array[], f: (ptrs: number[]) => T): T {
    const ptrs = bytes.map((b) => {
      const p = this.call((x) => x.pq_alloc(Math.max(1, b.length)), true);
      this.view(p, b.length).set(b);
      return p;
    });
    try {
      return f(ptrs);
    } finally {
      if (!this.stopped) ptrs.forEach((p, k) => this.x.pq_free(p, Math.max(1, bytes[k].length)));
    }
  }

  /** Free what the last read kept, unless the instance stopped. */
  readEnd(): void {
    if (!this.stopped) this.x.pq_read_end();
  }

  /** Drop the reader a read's calls kept (see `pq_plan`), unless the instance stopped. */
  planEnd(): void {
    if (!this.stopped) this.x.pq_plan(0, 0);
  }

  get exports(): Exports {
    return this.x;
  }
}
