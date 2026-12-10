// pqparser/node: open a Parquet file on disk.

import * as fs from "node:fs";
import { dtaError } from "./errors";
import { ParquetReader, type ParquetOptions } from "./parquet";

/**
 * Open a Parquet file by path, or by a file descriptor the caller owns
 * and closes. Opening reads only the footer; each read then reads,
 * through `fs.readSync`, only the parts of the file it needs.
 */
export function openParquetFile(file: string | number, options: ParquetOptions = {}): ParquetReader {
  const owned = typeof file === "string";
  // Without blocking: opening a named pipe to read waits for a writer.
  const fd = owned ? fs.openSync(file, fs.constants.O_RDONLY | (fs.constants.O_NONBLOCK ?? 0)) : file;
  try {
    const stat = fs.fstatSync(fd, { bigint: true });
    if (owned && !stat.isFile()) throw dtaError("DTA_IO", `${file} is not a regular file`);
    const length = Number(stat.size);
    const read = (into: Uint8Array, offset: number) => {
      let done = 0;
      while (done < into.length) {
        // Node rejects reads of 2 GiB or more, so take at most 1 GiB a time.
        const n = fs.readSync(fd, into, done, Math.min(into.length - done, 1 << 30), offset + done);
        if (n === 0) throw new RangeError("unexpected end of file");
        done += n;
      }
      // A file written over in place would give the new file's pages under
      // the old footer's columns: its size or modification time tells,
      // checked after the bytes are read so that a write during the read is
      // caught too. Not ctime, which a rename or chmod also moves.
      const now = fs.fstatSync(fd, { bigint: true });
      if (now.size !== stat.size || now.mtimeNs !== stat.mtimeNs) {
        throw new Error("the file changed after it was opened");
      }
    };
    return new ParquetReader(read, length, options, owned ? () => fs.closeSync(fd) : undefined);
  } catch (e) {
    if (owned) fs.closeSync(fd);
    throw e;
  }
}

export type { ParquetOptions, ParquetReader };
