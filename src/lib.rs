//! pqparser's wasm module: arrow-rs's Parquet reader behind a small C ABI.
//!
//! The module reads one file (each reader instantiates the module once),
//! through `host_read`, which JavaScript provides. `pq_open` reads the
//! footer, `pq_meta` describes it as JSON (the footer's facts, no
//! interpretation), `pq_read` decodes some columns over a window of rows
//! into flat buffers that `pq_directory` points at. What the columns mean
//! (types, the dta profile, missing values) is decided in TypeScript.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::RefCell;
use std::fmt::Write as _;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrowPrimitiveType};
use arrow_buffer::i256;
use arrow_schema::{DataType, TimeUnit as ArrowUnit};
use base64::Engine as _;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy,
    RowSelector,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::{Compression, LogicalType, TimeUnit};
use parquet::file::metadata::{FileMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataBuilder, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;

/// The allocator, with a budget: a file can declare a page of 2 GiB, a
/// dictionary of 500 million values or a list of a billion entries in a
/// few bytes, and arrow-rs allocates what it declares (and inflates gzip
/// and brotli pages whole) before it checks. Past the budget an allocation
/// fails, which stops the module (a trap) instead of growing it to 4 GiB.
struct Budget;

/// Bytes allocated now, the most that may be, and the size of an allocation refused (0: none).
static LIVE: AtomicUsize = AtomicUsize::new(0);
static LIMIT: AtomicUsize = AtomicUsize::new(usize::MAX);
static REFUSED: AtomicUsize = AtomicUsize::new(0);

/// The budget: `FLOOR` bytes, and `PER_BYTE` more per byte of the file, up
/// to `CEILING` (JavaScript reads the module's pointers as signed).
const FLOOR: usize = 256 << 20;
const PER_BYTE: usize = 16;
const CEILING: usize = 1 << 31;

impl Budget {
    /// Whether `more` bytes may be held, and `work` more allocated by this read.
    fn fits(more: usize, work: usize) -> bool {
        let fits = LIVE.load(Relaxed).saturating_add(more) <= LIMIT.load(Relaxed);
        if !fits {
            REFUSED.store(more.max(1), Relaxed);
        }
        fits && Work::fits(work)
    }
}

/// The work one read may do, as bytes allocated while it runs: arrow-rs
/// decompresses each page into a block of the size its header gives, so a
/// page of a hundred bytes can ask for 64 MiB, and a read of 2,048 row
/// groups of such pages took a minute. A read may allocate `WORK_FLOOR`
/// bytes, `WORK_PER_VALUE` more per value asked for, `WORK_PER_BYTE` more
/// per byte of pages it reads from the file, and `WORK_PER_TEXT` more per
/// byte of text or bytes it gives back (long text compresses far, and the
/// module's budget bounds what a read gives back); past that an allocation
/// fails, which stops the module, as the budget does. 64 a byte read is
/// well under what gzip (1,000 to 1), zstd and brotli (far more) inflate
/// to, and over what most data compresses by.
struct Work;

static METERED: AtomicBool = AtomicBool::new(false);
static WORK_DONE: AtomicU64 = AtomicU64::new(0);
static WORK_ALLOWED: AtomicU64 = AtomicU64::new(0);
static OVERWORKED: AtomicU64 = AtomicU64::new(0);

const WORK_FLOOR: u64 = 256 << 20;
const WORK_PER_VALUE: u64 = 64;
const WORK_PER_BYTE: u64 = 64;
const WORK_PER_TEXT: u64 = 8;

impl Work {
    fn fits(more: usize) -> bool {
        if !METERED.load(Relaxed) {
            return true;
        }
        let done = WORK_DONE.fetch_add(more as u64, Relaxed) + more as u64;
        let allowed = WORK_ALLOWED.load(Relaxed);
        if done > allowed {
            OVERWORKED.store(allowed.max(1), Relaxed);
            return false;
        }
        true
    }

    /// The bytes of pages read from the file, which allow more work.
    fn read(bytes: usize) {
        Work::allow((bytes as u64).saturating_mul(WORK_PER_BYTE));
    }

    fn allow(bytes: u64) {
        if METERED.load(Relaxed) {
            WORK_ALLOWED.fetch_add(bytes, Relaxed);
        }
    }
}

/// The meter, running from `start` until dropped.
struct Meter;

impl Meter {
    fn start(values: u64) -> Meter {
        WORK_DONE.store(0, Relaxed);
        WORK_ALLOWED.store(WORK_FLOOR.saturating_add(values.saturating_mul(WORK_PER_VALUE)), Relaxed);
        METERED.store(true, Relaxed);
        Meter
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        METERED.store(false, Relaxed);
    }
}

unsafe impl GlobalAlloc for Budget {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !Budget::fits(layout.size(), layout.size()) {
            return std::ptr::null_mut();
        }
        let p = System.alloc(layout);
        if !p.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !Budget::fits(layout.size(), layout.size()) {
            return std::ptr::null_mut();
        }
        let p = System.alloc_zeroed(layout);
        if !p.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        System.dealloc(p, layout);
        LIVE.fetch_sub(layout.size(), Relaxed);
    }

    /// dlmalloc's, which grows a block in place when it can. The budget
    /// counts both blocks, as dlmalloc may need both; the work, what it grew by.
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old = layout.size();
        if new_size > old && !Budget::fits(new_size, new_size - old) {
            return std::ptr::null_mut();
        }
        let q = System.realloc(p, layout, new_size);
        if !q.is_null() {
            if new_size > old {
                LIVE.fetch_add(new_size - old, Relaxed);
            } else {
                LIVE.fetch_sub(old - new_size, Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static ALLOCATOR: Budget = Budget;

#[link(wasm_import_module = "env")]
extern "C" {
    /// Copy `len` bytes of the file from `offset` to `ptr`; 0 on success.
    fn host_read(ptr: *mut u8, len: usize, offset: f64) -> i32;
}

/// The most bytes a page header may take.
const MAX_HEADER: u64 = 64 << 20;

/// The file, read through JavaScript.
#[derive(Clone, Copy)]
struct Host {
    len: u64,
}

struct HostRead {
    at: u64,
    end: u64,
    /// The file's length.
    len: u64,
}

/// The bytes of the file last read for page headers, where they start, and
/// how many of them were read: arrow-rs reads each page's header through a
/// reader of its own, so a buffer per reader read 64 KiB a page (12 GB for
/// a window of 200,000 pages of a 4 MB file). Headers that follow one
/// another are read from it. Each refill takes twice what was read from the
/// last, from `WINDOW_MIN` to `WINDOW` bytes: columns read in turn, a page
/// each, take a few dozen bytes a header, not 64 KiB.
struct Window {
    start: u64,
    bytes: Vec<u8>,
    used: u64,
}

/// The most and least bytes a window holds.
const WINDOW: u64 = 64 << 10;
const WINDOW_MIN: u64 = 64;

thread_local! {
    static WINDOW_CACHE: RefCell<Window> = const { RefCell::new(Window { start: 0, bytes: Vec::new(), used: WINDOW }) };
}

impl Read for HostRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // In u64: a file can be larger than wasm32's usize holds.
        let n = (buf.len() as u64).min(self.end.saturating_sub(self.at)) as usize;
        if n == 0 {
            return Ok(0);
        }
        // A read larger than a window (a long field) goes straight to the file.
        if n as u64 >= WINDOW {
            if unsafe { host_read(buf.as_mut_ptr(), n, self.at as f64) } != 0 {
                return Err(std::io::Error::other("reading the file failed"));
            }
            self.at += n as u64;
            return Ok(n);
        }
        WINDOW_CACHE.with(|w| {
            let mut w = w.borrow_mut();
            let held = w.start..w.start + w.bytes.len() as u64;
            if !held.contains(&self.at) {
                let take = (2 * w.used).clamp(WINDOW_MIN, WINDOW).min(self.len - self.at) as usize;
                w.used = 0;
                w.bytes.resize(take, 0);
                if unsafe { host_read(w.bytes.as_mut_ptr(), take, self.at as f64) } != 0 {
                    w.bytes.clear();
                    return Err(std::io::Error::other("reading the file failed"));
                }
                w.start = self.at;
            }
            let from = (self.at - w.start) as usize;
            let k = n.min(w.bytes.len() - from);
            buf[..k].copy_from_slice(&w.bytes[from..from + k]);
            w.used += k as u64;
            self.at += k as u64;
            Ok(k)
        })
    }
}

impl Length for Host {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Host {
    type T = HostRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        // arrow-rs reads page headers so (and the footer's last 8 bytes): a
        // header that runs on is cut off at `MAX_HEADER`, not read to the end.
        let end = self.len.min(start.saturating_add(MAX_HEADER));
        check_walked(self.len, start)?;
        Ok(HostRead { at: start.min(end), end, len: self.len })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if start.checked_add(length as u64).is_none_or(|e| e > self.len) {
            return Err(parquet::errors::ParquetError::EOF(format!(
                "bytes {start} to {} are past the end of the file",
                start + length as u64
            )));
        }
        Work::read(length);
        let mut v = vec![0u8; length];
        if length > 0 && unsafe { host_read(v.as_mut_ptr(), length, start as f64) } != 0 {
            return Err(parquet::errors::ParquetError::General("reading the file failed".into()));
        }
        check_indexed(start, length, &v)?;
        Ok(v.into())
    }
}

/// A column chunk that arrow-rs reads by walking its page headers (no
/// offset index; a leaf that does not repeat): its bytes, its row group's
/// rows, and where the reader of a read is in it.
struct Walk {
    start: u64,
    end: u64,
    rows: u64,
    at: Cursor,
}

/// Where a reader is in a chunk: the last header checked, its body, the
/// next header, whether a data page has been read, and the values of the
/// data pages read.
#[derive(Clone, Copy)]
struct Cursor {
    last: u64,
    body: u64,
    next: u64,
    data: bool,
    values: u64,
}

impl Cursor {
    fn new(start: u64) -> Cursor {
        Cursor { last: u64::MAX, body: u64::MAX, next: start, data: false, values: 0 }
    }
}

thread_local! {
    /// The chunks arrow-rs reads header by header, by start. arrow-rs skips
    /// a page by a V2 header's `num_rows` but decodes its `num_values`, and
    /// takes a dictionary page after a data page in a read that decodes it
    /// but not in one that skips it, so two reads gave different values for
    /// a row. Each header is checked as arrow-rs opens it.
    static WALKED: RefCell<Vec<Walk>> = const { RefCell::new(Vec::new()) };
    /// Whether the INT96 check's reader (see `check_int96`) is reading, and
    /// where it is in the chunks it walks, by their place in `WALKED`: it
    /// and the read's reader go on from call to call of a read, each from
    /// where it was, and one's place taken for the other's had a valid file
    /// refused ("a page header ... where none begins").
    static SECONDS_READING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SECONDS_WALKED: RefCell<std::collections::HashMap<usize, Cursor>> = RefCell::new(std::collections::HashMap::new());
}

/// The INT96 check's reader reading, until dropped.
struct SecondsReading;

impl SecondsReading {
    fn start() -> SecondsReading {
        SECONDS_READING.with(|s| s.set(true));
        SecondsReading
    }
}

impl Drop for SecondsReading {
    fn drop(&mut self) {
        SECONDS_READING.with(|s| s.set(false));
    }
}

/// The chunks of `meta` that `WALKED` follows: those of leaves that do not
/// repeat, with no offset index.
fn walked_chunks(meta: &ParquetMetaData) -> Vec<Walk> {
    let descr = meta.file_metadata().schema_descr();
    let index = meta.page_index();
    let mut chunks = Vec::new();
    for (g, rg) in meta.row_groups().iter().enumerate() {
        for (c, chunk) in rg.columns().iter().enumerate() {
            let indexed = index.is_some_and(|x| x.offset_index(g, c).is_some());
            let (Some((start, end)), false, false) = (chunk_range(chunk), indexed, descr.column(c).max_rep_level() > 0) else { continue };
            let (start, end) = (start as u64, end as u64);
            // An empty chunk, which may lie inside another (`check_layout`
            // passes it), would hide that one's pages from the lookup.
            if start == end {
                continue;
            }
            let rows = rg.num_rows().max(0) as u64;
            chunks.push(Walk { start, end, rows, at: Cursor::new(start) });
        }
    }
    chunks.sort_unstable_by_key(|w| w.start);
    chunks
}

/// An error if arrow-rs, opening the file at `at`, is at a page header of a
/// chunk `WALKED` follows that it may not read: one this reader does not
/// check, a V2 header whose rows are not its values, a data page that takes
/// the chunk past its row group's rows (arrow-rs would read the rest as the
/// next group's first rows, in a read that starts before it), or a
/// dictionary page after a data page. arrow-rs opens a chunk at its start, then at each
/// next header, or again at the last header or its body.
fn check_walked(len: u64, at: u64) -> parquet::errors::Result<()> {
    WALKED.with(|w| {
        let mut w = w.borrow_mut();
        let k = match w.binary_search_by_key(&at, |c| c.start) {
            Ok(k) => k,
            Err(0) => return Ok(()),
            Err(k) => k - 1,
        };
        let chunk = &mut w[k];
        let (start, end, rows) = (chunk.start, chunk.end, chunk.rows);
        if at >= end {
            return Ok(());
        }
        SECONDS_WALKED.with(|s| {
            let mut s = s.borrow_mut();
            let c = if SECONDS_READING.with(|r| r.get()) { s.entry(k).or_insert(Cursor::new(start)) } else { &mut chunk.at };
            walk_to(c, len, at, start, end, rows)
        })
    })
}

/// Check the header at `at` of a chunk of bytes `start` to `end` and
/// `rows` rows, for a reader at `c` in it (see `check_walked`).
fn walk_to(c: &mut Cursor, len: u64, at: u64, start: u64, end: u64, rows: u64) -> parquet::errors::Result<()> {
    if at != start && at != c.next && (at == c.last || at == c.body) {
        return Ok(());
    }
    if at == start {
        (c.data, c.values) = (false, 0);
    } else if at != c.next {
        return Err(general(format!("arrow-rs read a page header at byte {at}, where none begins")));
    }
    let fail = |why: &str| Err(general(format!("the page at byte {at}: {why}")));
    let most = (end - at).min(MAX_HEADER).min(len.saturating_sub(at));
    let Some(header) = header_at(len, at, most)? else {
        return fail("its header is one this reader does not check");
    };
    let body = at + header.len as u64;
    let Some(next) = u64::try_from(header.size).ok().and_then(|n| body.checked_add(n)).filter(|&n| n <= end) else {
        return fail("its size runs past its column chunk");
    };
    match header.ty {
        0 | 3 if header.rows.is_some_and(|r| Some(r) != header.values) => return fail("a V2 page whose rows are not its values"),
        0 | 3 => {
            c.values += header.values.map_or(0, |v| v.max(0) as u64);
            if c.values > rows {
                return fail("its values take its column chunk past its row group's rows");
            }
            c.data = true;
        }
        2 if c.data => return fail("a dictionary page after a data page"),
        2 => {}
        _ => return fail("not a data or dictionary page"),
    }
    (c.last, c.body, c.next) = (at, body, next);
    Ok(())
}

/// The page header at `at`, of at most `most` bytes, as `page_header`
/// reads it. Read from the window arrow-rs reads headers from, and refilled
/// from `at` as arrow-rs would refill it, so that arrow-rs, reading the
/// same header next, finds it there; a header longer than a window is read
/// from the file in growing parts.
fn header_at(len: u64, at: u64, most: u64) -> parquet::errors::Result<Option<PageHeader>> {
    let failed = || general("reading the file failed".into());
    if most == 0 || at >= len {
        return Ok(None);
    }
    let mut need = 1u64;
    loop {
        if need > WINDOW {
            // Longer than a window (statistics of tens of KiB): read field
            // by field, past the bytes of strings, in small parts.
            let mut b = HeaderBytes { start: at, size: most as usize, from: 0, held: Vec::new(), failed: false };
            let h = page_header(&mut b);
            return if b.failed { Err(failed()) } else { Ok(h) };
        }
        let (h, have) = WINDOW_CACHE.with(|w| {
            let mut w = w.borrow_mut();
            let end = w.start + w.bytes.len() as u64;
            if !(w.start <= at && at < end && end - at >= need.min(most)) {
                let take = (2 * w.used).clamp(WINDOW_MIN, WINDOW).max(need).min(len - at) as usize;
                w.used = 0;
                w.bytes.resize(take, 0);
                if unsafe { host_read(w.bytes.as_mut_ptr(), take, at as f64) } != 0 {
                    w.bytes.clear();
                    return Err(failed());
                }
                w.start = at;
            }
            let from = (at - w.start) as usize;
            let have = ((w.bytes.len() - from) as u64).min(most);
            Ok((page_header(&w.bytes[from..from + have as usize]), have))
        })?;
        if h.is_some() || have >= most {
            return Ok(h);
        }
        need = (have * 4).max(WINDOW_MIN);
    }
}

/// A page header's `size` bytes from `start` in the file, read in parts of
/// `HEADER_PART` bytes as `Thrift` asks for them: the bytes it skips are
/// not read.
struct HeaderBytes {
    start: u64,
    size: usize,
    from: usize,
    held: Vec<u8>,
    failed: bool,
}

const HEADER_PART: usize = 256;

impl ThriftBytes for &mut HeaderBytes {
    fn byte_at(&mut self, at: usize) -> Option<u8> {
        if at >= self.size || self.failed {
            return None;
        }
        if !(self.from..self.from + self.held.len()).contains(&at) {
            self.held.resize(HEADER_PART.min(self.size - at), 0);
            if unsafe { host_read(self.held.as_mut_ptr(), self.held.len(), (self.start + at as u64) as f64) } != 0 {
                self.failed = true;
                return None;
            }
            self.from = at;
        }
        Some(self.held[at - self.from])
    }

    fn size(&self) -> usize {
        self.size
    }
}

fn general(why: String) -> parquet::errors::ParquetError {
    parquet::errors::ParquetError::General(why)
}

/// What a page that an offset index locates must be: a data page of so
/// many rows, or (the bytes before the first, which arrow-rs reads as the
/// dictionary) no data page.
#[derive(Clone, Copy)]
enum Slot {
    Rows(i64),
    NoData,
}

thread_local! {
    /// The pages the offset indexes of columns that do not repeat locate,
    /// by offset and length, in order. arrow-rs reads such a page whole,
    /// skips pages by the index's rows but decodes the values a page holds:
    /// a page that held other rows than the index gives it shifted the rows
    /// after it, only in reads that decoded it, so two reads gave different
    /// values for a row. Reading a page checks it here.
    static INDEXED: RefCell<Vec<(u64, u64, Slot)>> = const { RefCell::new(Vec::new()) };
}

/// The pages of `meta`'s offset indexes (see `INDEXED`), of leaves that do not repeat.
fn indexed_pages(meta: &ParquetMetaData) -> Vec<(u64, u64, Slot)> {
    let mut pages = Vec::new();
    let Some(index) = meta.page_index() else { return pages };
    let descr = meta.file_metadata().schema_descr();
    for (g, rg) in meta.row_groups().iter().enumerate() {
        for (c, chunk) in rg.columns().iter().enumerate() {
            let Some(oi) = index.offset_index(g, c) else { continue };
            let (Some((start, _)), false) = (chunk_range(chunk), descr.column(c).max_rep_level() > 0) else { continue };
            let locations = oi.page_locations();
            if let Some(first) = locations.first().filter(|p| p.offset > start) {
                pages.push((start as u64, (first.offset - start) as u64, Slot::NoData));
            }
            for (k, p) in locations.iter().enumerate() {
                let next = locations.get(k + 1).map_or(rg.num_rows(), |n| n.first_row_index);
                pages.push((p.offset as u64, p.compressed_page_size as u64, Slot::Rows(next - p.first_row_index)));
            }
        }
    }
    pages.sort_unstable_by_key(|p| p.0);
    pages
}

/// An error if `bytes`, read at `start`, are a page `INDEXED` holds that is not what it must be.
fn check_indexed(start: u64, length: usize, bytes: &[u8]) -> parquet::errors::Result<()> {
    let slot = INDEXED.with(|x| {
        let x = x.borrow();
        x.binary_search_by_key(&start, |p| p.0).ok().map(|k| x[k]).filter(|p| p.1 == length as u64).map(|p| p.2)
    });
    let Some(slot) = slot else { return Ok(()) };
    let fail = |why: String| Err(parquet::errors::ParquetError::General(why));
    match (slot, page_values(bytes)) {
        (_, None) => fail(format!("the page at byte {start} that an offset index locates has a header this reader does not check")),
        (Slot::Rows(rows), Some(Some(n))) if i64::from(n) != rows => {
            fail(format!("the page at byte {start} holds {n} rows where its offset index gives it {rows}"))
        }
        (Slot::Rows(_), Some(None)) => fail(format!("the page at byte {start} that an offset index locates is not a data page")),
        (Slot::NoData, Some(Some(_))) => fail(format!("the data page at byte {start} is where its chunk's dictionary is read")),
        _ => Ok(()),
    }
}

/// A page header as arrow-rs takes it: its length in bytes, page type,
/// compressed size, and, for a data page, `num_values` (and a V2 page's
/// `num_rows`); `None` for a header that does not read, or that arrow-rs
/// might read otherwise: a field it reads by its id given another type, or
/// given twice.
struct PageHeader {
    len: usize,
    ty: i32,
    size: i32,
    values: Option<i32>,
    rows: Option<i32>,
}

fn page_header<B: ThriftBytes>(b: B) -> Option<PageHeader> {
    const I32: u8 = 5;
    const STRUCT: u8 = 12;
    let mut t = Thrift { b, at: 0 };
    let (mut last, mut seen) = (0i16, 0u32);
    let (mut ty, mut size, mut v1, mut v2) = (None, None, None, None);
    while let Some((id, ft)) = t.field(&mut last)? {
        if (1..=8).contains(&id) {
            if seen & 1 << id != 0 {
                return None;
            }
            seen |= 1 << id;
        }
        match id {
            1..=4 => {
                let v = (ft == I32).then(|| t.i32())??;
                if id == 1 {
                    ty = Some(v);
                } else if id == 3 {
                    size = Some(v);
                }
            }
            5 | 8 if ft == STRUCT => {
                let n = header_struct(&mut t, if id == 5 { &[(1, I32), (2, I32), (3, I32), (4, I32)] } else { V2 })?;
                if id == 5 {
                    v1 = Some(n);
                } else {
                    v2 = Some(n);
                }
            }
            6 if ft == STRUCT => drop(header_struct(&mut t, &[])?),
            7 if ft == STRUCT => drop(header_struct(&mut t, &[(1, I32), (2, I32), (3, 1)])?),
            5..=8 => return None,
            _ => t.skip(ft, true, 0)?,
        }
    }
    let (ty, size) = (ty?, size?);
    let (values, rows) = match ty {
        0 => (Some(v1?.0?), None),
        3 => {
            let (values, rows) = v2?;
            (Some(values?), Some(rows?))
        }
        1 | 2 => (None, None),
        _ => return None,
    };
    Some(PageHeader { len: t.at, ty, size, values, rows })
}

/// The values a page header says its page holds, as arrow-rs takes them
/// (`num_values` of the header for its type), or `Some(None)` for a page
/// that is not a data page; `None` for a header `page_header` refuses.
fn page_values(b: &[u8]) -> Option<Option<i32>> {
    page_header(b).map(|h| h.values)
}

/// DataPageHeaderV2's fields that arrow-rs reads by id: six i32s and a boolean.
const V2: &[(i16, u8)] = &[(1, 5), (2, 5), (3, 5), (4, 5), (5, 5), (6, 5), (7, 1)];

/// A page header's struct, whose fields `typed` (id, type; a boolean as 1)
/// arrow-rs reads by id: its fields 1 and 3, when they are i32s, or `None`
/// for each it lacks; `None` if a typed field has another type or comes twice.
fn header_struct<B: ThriftBytes>(t: &mut Thrift<B>, typed: &[(i16, u8)]) -> Option<(Option<i32>, Option<i32>)> {
    let (mut last, mut seen, mut first, mut third) = (0i16, 0u32, None, None);
    while let Some((id, ft)) = t.field(&mut last)? {
        let Some(&(_, want)) = typed.iter().find(|f| f.0 == id) else {
            t.skip(ft, true, 1)?;
            continue;
        };
        if seen & 1 << id != 0 {
            return None;
        }
        seen |= 1 << id;
        match (want, ft) {
            (1, 1 | 2) => {}
            (5, 5) => {
                let v = t.i32()?;
                if id == 1 {
                    first = Some(v);
                } else if id == 3 {
                    third = Some(v);
                }
            }
            _ => return None,
        }
    }
    Some((first, third))
}

/// What one read leaves for JavaScript, per column.
enum Out {
    Number {
        values: Vec<f64>,
        codes: Vec<u8>,
    },
    BigInt {
        values: Vec<i64>,
        codes: Vec<u8>,
    },
    /// Every row's bytes, end to end, with their ends, nulls and (text
    /// not all ASCII) ends in UTF-16 units; or, with `codes`, the distinct
    /// values the rows use, and a code per row into them (`u32::MAX` for a null).
    Text {
        bytes: Vec<u8>,
        ends: Vec<u32>,
        missing: Vec<u8>,
        utf16: Option<Vec<u32>>,
        codes: Option<Vec<u32>>,
    },
}

struct State {
    file: Host,
    meta: Arc<ParquetMetaData>,
    /// The footer as decoded, when it had to be mended; else read again when needed.
    footer: Option<Vec<u8>>,
    /// Columns whose annotation did not fit their physical type, and why: the annotation was dropped.
    ignored: Vec<(String, String)>,
    arrow: Option<ArrowReaderMetadata>,
    /// Whether text is read as bytes (and mended) because some was not UTF-8.
    lossy: bool,
    /// How arrow-rs reads INT96 columns in seconds, to find values that nanoseconds do not hold.
    seconds: Option<ArrowReaderMetadata>,
    outs: Vec<Out>,
    directory: Vec<u32>,
    /// The rows of the read in progress ([start, count], ascending and
    /// apart), which JavaScript asks for in calls of a few at a time (see
    /// `pq_plan`), and arrow-rs's reader of them, kept from call to call.
    plan: Vec<(u64, u64)>,
    stream: Option<Stream>,
    /// The same for the INT96 columns in seconds (see `check_int96`).
    seconds_stream: Option<Stream>,
}

/// A reader of a plan's rows from row `done` of them on to row `end` of
/// them (`done` `None`: of one call's rows, which no call goes on from),
/// for the top-level
/// `fields` read as `modes`, and the rows of a batch it gave that a call
/// did not take. A reader made for each call decoded a page again in every
/// call that reached it: a page of 2 million rows was fetched and decoded
/// 8 times, one of 4 million 16.
struct Stream {
    fields: Vec<usize>,
    modes: Vec<u8>,
    done: Option<u64>,
    end: u64,
    reader: ParquetRecordBatchReader,
    pending: Option<arrow_array::RecordBatch>,
}

thread_local! {
    static STATE: RefCell<Option<State>> = const { RefCell::new(None) };
    static RESULT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Hand `bytes` to JavaScript (`pq_result` and `pq_result_len`).
fn result(bytes: Vec<u8>) {
    RESULT.with(|r| *r.borrow_mut() = bytes);
}

/// An error: its message, and -1 (the file is damaged), -2 (the column
/// cannot be read so), -3 (the file is larger than this reader reads) or
/// -4 (a value is beyond what the column, read so, holds: a RangeError).
struct Fail(f64, String);

impl From<String> for Fail {
    fn from(message: String) -> Self {
        Fail(-1.0, message)
    }
}

impl From<&str> for Fail {
    fn from(message: &str) -> Self {
        Fail(-1.0, message.to_string())
    }
}

/// Run `f` on the open file; an error's message becomes the result, and its code is returned.
fn with_state(f: impl FnOnce(&mut State) -> Result<f64, Fail>) -> f64 {
    STATE.with(|s| match s.borrow_mut().as_mut() {
        Some(state) => f(state).unwrap_or_else(|Fail(code, message)| {
            result(message.into_bytes());
            code
        }),
        None => {
            result(b"no file is open".to_vec());
            -1.0
        }
    })
}

#[no_mangle]
pub extern "C" fn pq_alloc(n: usize) -> *mut u8 {
    let mut v = Vec::<u8>::with_capacity(n);
    let p = v.as_mut_ptr();
    std::mem::forget(v);
    p
}

/// # Safety
/// `p` came from `pq_alloc(n)`.
#[no_mangle]
pub unsafe extern "C" fn pq_free(p: *mut u8, n: usize) {
    drop(Vec::from_raw_parts(p, 0, n));
}

#[no_mangle]
pub extern "C" fn pq_result() -> *const u8 {
    RESULT.with(|r| r.borrow().as_ptr())
}

#[no_mangle]
pub extern "C" fn pq_result_len() -> usize {
    RESULT.with(|r| r.borrow().len())
}

/// Read the footer (and offset indexes) of a file of `len` bytes; 0 on success.
#[no_mangle]
pub extern "C" fn pq_open(len: f64) -> f64 {
    // A panic's message, for JavaScript to read after the trap.
    std::panic::set_hook(Box::new(|info| {
        let _ = RESULT.try_with(|r| r.try_borrow_mut().map(|mut r| *r = info.to_string().into_bytes()));
    }));
    let file = Host { len: len as u64 };
    LIMIT.store(FLOOR.saturating_add((len as usize).saturating_mul(PER_BYTE)).min(CEILING), Relaxed);
    match load(&file) {
        Ok(Loaded { meta, footer, ignored }) => {
            INDEXED.with(|x| *x.borrow_mut() = indexed_pages(&meta));
            WALKED.with(|x| *x.borrow_mut() = walked_chunks(&meta));
            SECONDS_WALKED.with(|x| x.borrow_mut().clear());
            STATE.with(|s| {
                *s.borrow_mut() = Some(State {
                    file,
                    meta: Arc::new(meta),
                    footer,
                    ignored,
                    arrow: None,
                    lossy: false,
                    seconds: None,
                    outs: Vec::new(),
                    directory: Vec::new(),
                    plan: Vec::new(),
                    stream: None,
                    seconds_stream: None,
                })
            });
            0.0
        }
        Err(Fail(code, message)) => {
            result(message.into_bytes());
            code
        }
    }
}

struct Loaded {
    meta: ParquetMetaData,
    footer: Option<Vec<u8>>,
    ignored: Vec<(String, String)>,
}

/// The most bytes the offset indexes may span: arrow-rs reads them in one
/// piece, gaps between them included.
const MAX_INDEX_SPAN: i64 = 64 << 20;

/// Whether the file has offset indexes, spanning at most `MAX_INDEX_SPAN`
/// bytes, and at most that many in all (arrow-rs reads each chunk's from
/// its own range, so ranges that overlap would be read many times).
fn offset_indexes_fit(meta: &ParquetMetaData) -> bool {
    let (mut lo, mut hi, mut all) = (i64::MAX, i64::MIN, 0i64);
    for c in meta.row_groups().iter().flat_map(|g| g.columns()) {
        if let (Some(at), Some(n)) = (c.offset_index_offset(), c.offset_index_length()) {
            lo = lo.min(at);
            hi = hi.max(at.saturating_add(i64::from(n)));
            all = all.saturating_add(i64::from(n).max(0));
        }
    }
    lo <= hi && hi.saturating_sub(lo) <= MAX_INDEX_SPAN && all <= MAX_INDEX_SPAN
}

/// Whether every offset index lists its chunk's pages in order, apart and
/// within the chunk, from its first row: arrow-rs reads the pages where
/// they say, so an index that named one page many times would have it
/// decoded many times.
fn offset_indexes_sound(meta: &ParquetMetaData) -> bool {
    let Some(index) = meta.page_index() else { return true };
    for (g, rg) in meta.row_groups().iter().enumerate() {
        for (c, chunk) in rg.columns().iter().enumerate() {
            let Some(oi) = index.offset_index(g, c) else { continue };
            let Some((start, end)) = chunk_range(chunk) else { return false };
            let (mut at, mut row) = (start, -1i64);
            // arrow-rs reads the bytes before the first page as the
            // dictionary, their length cast to i32.
            if oi.page_locations().first().is_some_and(|p| p.offset.saturating_sub(start) > i64::from(i32::MAX)) {
                return false;
            }
            for (k, p) in oi.page_locations().iter().enumerate() {
                let first = if k == 0 { p.first_row_index == 0 } else { p.first_row_index > row };
                let size = i64::from(p.compressed_page_size);
                if !first || p.first_row_index >= rg.num_rows() || size <= 0 || p.offset < at || p.offset.saturating_add(size) > end {
                    return false;
                }
                (at, row) = (p.offset + size, p.first_row_index);
            }
        }
    }
    true
}

/// A column chunk's bytes, as arrow-rs reads them (`byte_range`, which
/// panics where this is `None`): from its dictionary page, or else its first
/// data page, to its compressed size further.
fn chunk_range(c: &parquet::file::metadata::ColumnChunkMetaData) -> Option<(i64, i64)> {
    let start = c.dictionary_page_offset().unwrap_or(c.data_page_offset());
    let size = c.compressed_size();
    (start >= 0 && size >= 0).then(|| (start, start.saturating_add(size)))
}

/// The most column chunks a file may have, and the most columns (leaf or
/// top-level). JavaScript keeps about 160 bytes of objects for each chunk
/// it opens (and twice that while it opens), and about 500 for each
/// column, past what the module's budget bounds: a footer of 4 million
/// chunks took 1.9 GB of JavaScript heap, and one of 3 million columns and
/// no row groups (so no chunks) 1.5 GB; a heap smaller than that ended
/// Node, which no caller can catch.
const MAX_CHUNKS: usize = 1_000_000;

/// An error unless each row group's rows are 0 to `i32::MAX` (arrow-rs
/// counts rows in usize and isize, 32 bits in wasm32: a row group of 2^31
/// rows read none, and one of 3 * (2^31 - 1) read nulls for its last
/// rows), and the column chunks share no bytes (each would be decoded again
/// for every chunk that holds it), and there are at most `MAX_CHUNKS` chunks and columns,
/// and every chunk is in this file: one whose `file_path` names another
/// file (as a dataset's `_metadata` file does) would read this file's bytes
/// at that file's offsets.
fn check_layout(meta: &ParquetMetaData) -> Result<(), Fail> {
    let chunks = meta.row_groups().iter().map(|g| g.columns().len()).fold(0usize, usize::saturating_add);
    if chunks > MAX_CHUNKS {
        return Err(Fail(-3.0, format!("the file has {chunks} column chunks, more than the {MAX_CHUNKS} this reader opens")));
    }
    let schema = meta.file_metadata().schema_descr();
    let columns = schema.num_columns().max(schema.root_schema().get_fields().len());
    if columns > MAX_CHUNKS {
        return Err(Fail(-3.0, format!("the file has {columns} columns, more than the {MAX_CHUNKS} this reader opens")));
    }
    let mut total = 0i64;
    for (g, rg) in meta.row_groups().iter().enumerate() {
        let rows = rg.num_rows();
        if rows < 0 {
            return Err(format!("row group {} has {rows} rows", g + 1).into());
        }
        if rows > i64::from(i32::MAX) {
            return Err(Fail(-3.0, format!("row group {} has {rows} rows, more than the 2147483647 this reader reads", g + 1)));
        }
        total = total.saturating_add(rows);
    }
    if total > SAFE as i64 {
        return Err(Fail(-3.0, format!("the file has {total} rows, more than JavaScript counts exactly")));
    }
    let mut ranges = Vec::new();
    for (g, rg) in meta.row_groups().iter().enumerate() {
        for (c, chunk) in rg.columns().iter().enumerate() {
            if let Some(path) = chunk.file_path().filter(|p| !p.is_empty()) {
                return Err(format!(
                    "row group {}'s column chunk {} is in another file, {path:?}, which this reader does not open",
                    g + 1,
                    c + 1
                )
                .into());
            }
            let (start, end) =
                chunk_range(chunk).ok_or_else(|| format!("row group {}'s column chunk {} has a negative offset or size", g + 1, c + 1))?;
            if end > start {
                ranges.push((start, end, g, c));
            }
        }
    }
    ranges.sort_unstable();
    for w in ranges.windows(2) {
        let ((_, end, g, c), (start, _, h, d)) = (w[0], w[1]);
        if start < end {
            return Err(format!(
                "row group {}'s column chunk {} and row group {}'s column chunk {} share bytes of the file",
                g + 1,
                c + 1,
                h + 1,
                d + 1
            )
            .into());
        }
    }
    Ok(())
}

/// The footer alone: the offset indexes are read after, by `with_offset_indexes`.
fn footer_only(r: ParquetMetaDataReader) -> ParquetMetaDataReader {
    r.with_column_index_policy(PageIndexPolicy::Skip).with_offset_index_policy(PageIndexPolicy::Skip)
}

/// The metadata with the offset indexes, when the file has them, they span
/// at most `MAX_INDEX_SPAN` bytes, and they read. They only spare a read
/// some pages, so without them a file reads the same.
fn with_offset_indexes(file: &Host, meta: ParquetMetaData) -> ParquetMetaData {
    if !offset_indexes_fit(&meta) {
        return meta;
    }
    let mut r = ParquetMetaDataReader::new_with_metadata(meta.clone())
        .with_column_index_policy(PageIndexPolicy::Skip)
        .with_offset_index_policy(PageIndexPolicy::Optional);
    match r.read_page_indexes(file).and_then(|_| r.finish()) {
        Ok(m) if offset_indexes_sound(&m) => m,
        _ => meta,
    }
}

/// The file's footer as bytes.
fn footer_bytes(file: &Host) -> Result<Vec<u8>, String> {
    Ok(footer_read(file)?.to_vec())
}

/// The file's footer, as the file gives it.
fn footer_read(file: &Host) -> Result<Bytes, String> {
    if file.len < 12 {
        return Err("the file is too short to be Parquet".into());
    }
    let tail = file.get_bytes(file.len - 8, 8).map_err(|e| e.to_string())?;
    if tail[4..] != *b"PAR1" {
        return Err("the file does not end in PAR1, so it is not Parquet (or is encrypted)".into());
    }
    let n = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
    if n + 8 > file.len {
        return Err("the footer's length runs past the start of the file".into());
    }
    file.get_bytes(file.len - 8 - n, n as usize).map_err(|e| e.to_string())
}

/// The footer, and the offset indexes when there are any and they read.
fn load(file: &Host) -> Result<Loaded, Fail> {
    reserve_for_footer(file);
    // The footer as the file has it, walked before it is decoded and let
    // go; a footer that does not read gives arrow-rs's error first, below.
    let repeats = footer_read(file).map(|footer| repeated_field(&footer));
    let loaded = mend(file)?;
    match repeats? {
        Some(Some(id)) => {
            return Err(format!("the footer gives field {id} of a struct twice, which Parquet readers read differently").into())
        }
        None => return Err("the footer could not be checked for fields given twice".into()),
        Some(None) => {}
    }
    check_layout(&loaded.meta)?;
    Ok(loaded)
}

/// Whether some struct of the footer gives a field more than once (its
/// id), or `None` when the footer does not walk to its end. arrow-rs takes
/// the first of two schema lists and pyarrow the last, so one file would
/// read as different columns in each.
fn repeated_field(footer: &[u8]) -> Option<Option<i16>> {
    Thrift { b: footer, at: 0 }.repeated_in(12, 0)
}

impl Thrift<&[u8]> {
    /// Skip a value of type `ty`, as `skip` does, and give a field id that
    /// a struct within it repeats; `None` when the bytes do not read. Deeper
    /// than `skip`: arrow-rs skips an unknown field 64 deep from that field,
    /// which may itself be a dozen deep.
    fn repeated_in(&mut self, ty: u8, depth: usize) -> Option<Option<i16>> {
        if depth > 128 {
            return None;
        }
        match ty {
            9 | 10 => {
                let x = self.byte()?;
                let n = if x >> 4 == 15 { self.varint()? } else { u64::from(x >> 4) };
                if !matches!(x & 0x0f, 9..=12) {
                    // No structs inside: skipped as `skip` does.
                    for _ in 0..n {
                        self.skip(x & 0x0f, false, 0)?;
                    }
                    return Some(None);
                }
                for _ in 0..n {
                    if let Some(id) = self.repeated_in(x & 0x0f, depth + 1)? {
                        return Some(Some(id));
                    }
                }
                Some(None)
            }
            11 => {
                let n = self.varint()?;
                if n > 0 {
                    let kv = self.byte()?;
                    for _ in 0..n {
                        for ty in [kv >> 4, kv & 0x0f] {
                            if let Some(id) = self.repeated_in(ty, depth + 1)? {
                                return Some(Some(id));
                            }
                        }
                    }
                }
                Some(None)
            }
            12 => {
                // A struct's fields (the footer is one, from its first byte).
                let (mut last, mut low, mut high) = (0i16, 0u64, Vec::new());
                while let Some((id, t)) = self.field(&mut last)? {
                    let fresh = match u32::try_from(id) {
                        Ok(k) if k < 64 => {
                            let bit = 1u64 << k;
                            let fresh = low & bit == 0;
                            low |= bit;
                            fresh
                        }
                        _ => match high.binary_search(&id) {
                            Ok(_) => false,
                            Err(at) => {
                                high.insert(at, id);
                                true
                            }
                        },
                    };
                    if !fresh {
                        return Some(Some(id));
                    }
                    if matches!(t, 9..=12) {
                        if let Some(id) = self.repeated_in(t, depth + 1)? {
                            return Some(Some(id));
                        }
                    } else {
                        self.skip(t, true, 0)?;
                    }
                }
                Some(None)
            }
            _ => self.skip(ty, false, 0).map(|_| None),
        }
    }
}

/// Grow the module's memory once by about what decoding the footer takes:
/// grown in the small steps arrow-rs's allocations ask for, a footer of
/// 240,000 row groups (61 MB) took 6.6 s to read, against 2.2 s so. Only
/// for a footer the file holds: memory, once grown, stays.
fn reserve_for_footer(file: &Host) {
    if file.len < 12 {
        return;
    }
    let Ok(tail) = file.get_bytes(file.len - 8, 8) else { return };
    let n = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
    if tail[4..] != *b"PAR1" || n + 8 > file.len {
        return;
    }
    let n = n as usize;
    let room = LIMIT.load(Relaxed).saturating_sub(LIVE.load(Relaxed)) / 2;
    let mut v = Vec::<u8>::new();
    if v.try_reserve_exact(n.saturating_mul(12).min(room)).is_err() {
        REFUSED.store(0, Relaxed);
    }
}

/// How many bytes of footer the mending may decode in all: 8 times the
/// footer, and 16 MiB. Mending a footer of 64 names each on 64 columns took
/// 4 s at 55 KB, 19 s at 300 KB.
struct Mending {
    left: usize,
    /// Whether a charge did not fit.
    spent: bool,
}

impl Mending {
    /// The footer decoded, or `None` when the mending has decoded all it may.
    fn decode(&mut self, footer: &[u8]) -> Option<Result<ParquetMetaData, String>> {
        self.charge(footer.len())?;
        Some(ParquetMetaDataReader::decode_metadata(footer).map_err(|e| e.to_string()))
    }

    /// Take `n` bytes from what is left; when they are not there, `None`, and the mending is spent.
    fn charge(&mut self, n: usize) -> Option<()> {
        match self.left.checked_sub(n) {
            Some(left) => {
                self.left = left;
                Some(())
            }
            None => {
                self.spent = true;
                None
            }
        }
    }

    fn spent(&self) -> bool {
        self.spent
    }
}

/// The footer, read as arrow-rs reads it or else mended, and the offset indexes.
fn mend(file: &Host) -> Result<Loaded, Fail> {
    let e = match footer_only(ParquetMetaDataReader::new()).parse_and_finish(file) {
        Ok(meta) if !zero_dictionary_offset(&meta) && !unknown_logical(&meta) => {
            return Ok(Loaded { meta: true_rows(with_offset_indexes(file, meta)), footer: None, ignored: Vec::new() })
        }
        Ok(_) => None,
        Err(e) => Some(e.to_string()),
    };
    let mut footer = footer_bytes(file).map_err(|f| e.clone().unwrap_or(f))?;
    let mut work = Mending { left: footer.len().saturating_mul(8).saturating_add(16 << 20), spent: false };
    // arrow-rs refuses some footers other readers take; each is mended and
    // the footer read again, while the mending may decode more.
    let mut ignored = Vec::new();
    let mut first: Option<String> = None;
    let mut tries = 0;
    let mut meta = loop {
        let e = match work.decode(&footer) {
            Some(Ok(meta)) => break meta,
            Some(Err(e)) => e,
            None => return Err(first.unwrap_or_else(|| "the footer needs more mending than it may have".into()).into()),
        };
        let first = first.get_or_insert_with(|| e.clone());
        tries += 1;
        let mended = if tries > 64 {
            None
        } else if e.contains("DECIMAL logical type") {
            // Parquet2.jl gives a DECIMAL's precision and scale in its
            // logical type alone: they are added.
            decimal_fields(&footer)
        } else if let Some(name) = misfit(&e) {
            // An annotation that does not fit the physical type (UUID on an
            // INT32, TIMESTAMP on a FIXED_LEN_BYTE_ARRAY): the column is read
            // as its physical type, as parquet-testing's README asks. Only
            // the elements of that name whose annotation was refused.
            let mended = drop_misfits(&footer, name, &e, &mut work);
            if mended.is_some() {
                ignored.push((name.to_string(), e.trim_start_matches("Parquet error: ").to_string()));
            }
            mended
        } else {
            // A column chunk's field of the wrong type (Dremio writes a list
            // where Parquet has bloom_filter_length): it is left out.
            drop_misfit_fields(&footer)
        };
        footer = mended.ok_or_else(|| if work.spent() { first.clone() } else { e })?;
    };
    if zero_dictionary_offset(&meta) {
        footer = drop_misfit_fields(&footer).ok_or("a column chunk's dictionary page is at byte 0")?;
        meta = ParquetMetaDataReader::decode_metadata(&footer).map_err(|e| e.to_string())?;
    }
    if unknown_logical(&meta) {
        // A logical type newer than arrow-rs: arrow-rs reads the footer but
        // cannot read the column, or (for an integer) any column. Parquet
        // asks readers to ignore it, so the column is read as its physical type.
        footer = drop_unknown_logical(&footer).ok_or("the footer could not be mended")?;
        meta = ParquetMetaDataReader::decode_metadata(&footer).map_err(|e| e.to_string())?;
    }
    Ok(Loaded { meta: true_rows(with_offset_indexes(file, meta)), footer: Some(footer), ignored })
}

/// The metadata with the file's rows the sum of its row groups' rows,
/// where the footer says otherwise (parquet-rs 0.3 wrote 0): arrow-rs
/// reads no more rows than the footer's count. At most `i32::MAX`: arrow-rs
/// makes its batches no larger than the count, cast to wasm32's usize, so
/// 2^32 rows made batches of none. (The rows JavaScript counts are the
/// row groups'.)
fn true_rows(meta: ParquetMetaData) -> ParquetMetaData {
    let rows = meta.row_groups().iter().fold(0i64, |n, g| n.saturating_add(g.num_rows())).clamp(0, i64::from(i32::MAX));
    let fm = meta.file_metadata();
    if fm.num_rows() == rows {
        return meta;
    }
    let file = FileMetaData::new(
        fm.version(),
        rows,
        fm.created_by().map(str::to_string),
        fm.key_value_metadata().cloned(),
        fm.schema_descr_ptr(),
        fm.column_orders().cloned(),
    );
    let mut b = ParquetMetaDataBuilder::from(meta);
    let (groups, index) = (b.take_row_groups(), b.take_page_index());
    ParquetMetaDataBuilder::new(file).set_row_groups(groups).set_page_index(index).build()
}

/// The field arrow-rs names when an annotation does not fit its physical type.
fn misfit(e: &str) -> Option<&str> {
    const FITS: [&str; 4] =
        ["annotate", "is incompatible with converted type", "cannot be applied to a primitive type", "Cannot use millisecond unit"];
    if !FITS.iter().any(|f| e.contains(f)) {
        return None;
    }
    // "TYPE cannot annotate field 'NAME' because ...", where TYPE is one
    // word; else "... for field 'NAME'" at the end, after text of arrow-rs's
    // own that holds no " for field '".
    let message = e.strip_prefix("Parquet error: ").unwrap_or(e);
    if let Some(rest) = message.split_once(' ').and_then(|(_, rest)| rest.strip_prefix("cannot annotate field '")) {
        return rest.get(..rest.rfind("' because")?);
    }
    let at = message.find(" for field '")? + " for field '".len();
    message[at..].strip_suffix('\'')
}

/// Whether a column has a logical type newer than arrow-rs.
fn unknown_logical(meta: &ParquetMetaData) -> bool {
    meta.file_metadata().schema_descr().columns().iter().any(|c| matches!(c.logical_type_ref(), Some(LogicalType::_Unknown { .. })))
}

/// Thrift's compact protocol, as far as the footer's mending and page
/// headers need it, over bytes in memory or (`HeaderBytes`) in the file.
struct Thrift<B> {
    b: B,
    at: usize,
}

/// Bytes `Thrift` reads: the byte at `at`, and how many there are.
trait ThriftBytes {
    fn byte_at(&mut self, at: usize) -> Option<u8>;
    fn size(&self) -> usize;
}

impl ThriftBytes for &[u8] {
    fn byte_at(&mut self, at: usize) -> Option<u8> {
        self.get(at).copied()
    }

    fn size(&self) -> usize {
        self.len()
    }
}

impl<B: ThriftBytes> Thrift<B> {
    fn byte(&mut self) -> Option<u8> {
        let x = self.b.byte_at(self.at)?;
        self.at += 1;
        Some(x)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let x = self.byte()?;
            v |= u64::from(x & 0x7f) << shift;
            if x & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    /// ZigZag in 64 bits, then cut to 32, as arrow-rs reads an i32.
    fn i32(&mut self) -> Option<i32> {
        let v = self.varint()?;
        Some(((v >> 1) as i64 ^ -((v & 1) as i64)) as i32)
    }

    /// The next field's id and type, or `None` at the struct's end.
    fn field(&mut self, last: &mut i16) -> Option<Option<(i16, u8)>> {
        let x = self.byte()?;
        if x == 0 {
            return Some(None);
        }
        *last = match x >> 4 {
            0 => self.i32()? as i16,
            delta => last.checked_add(delta as i16)?,
        };
        Some(Some((*last, x & 0x0f)))
    }

    /// Skip a value of type `ty` (`in_field`: a bool's value is in the field header).
    fn skip(&mut self, ty: u8, in_field: bool, depth: usize) -> Option<()> {
        if depth > 64 {
            return None;
        }
        match ty {
            1 | 2 if in_field => {}
            1..=3 => self.at = self.at.checked_add(1)?,
            4..=6 => drop(self.varint()?),
            7 => self.at = self.at.checked_add(8)?,
            // A UUID: 16 bytes, as arrow-rs skips it.
            13 => self.at = self.at.checked_add(16)?,
            8 => {
                let n = usize::try_from(self.varint()?).ok()?;
                self.at = self.at.checked_add(n)?;
            }
            9 | 10 => {
                let x = self.byte()?;
                let n = if x >> 4 == 15 { self.varint()? } else { u64::from(x >> 4) };
                for _ in 0..n {
                    self.skip(x & 0x0f, false, depth + 1)?;
                }
            }
            11 => {
                let n = self.varint()?;
                if n > 0 {
                    let kv = self.byte()?;
                    for _ in 0..n {
                        self.skip(kv >> 4, false, depth + 1)?;
                        self.skip(kv & 0x0f, false, depth + 1)?;
                    }
                }
            }
            12 => {
                let mut last = 0;
                while let Some((_, t)) = self.field(&mut last)? {
                    self.skip(t, true, depth + 1)?;
                }
            }
            _ => return None,
        }
        (self.at <= self.b.size()).then_some(())
    }
}

fn varint(out: &mut Vec<u8>, mut z: u64) {
    while z >= 0x80 {
        out.push(z as u8 | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

fn zigzag(v: i32) -> u64 {
    u64::from(((v << 1) ^ (v >> 31)) as u32)
}

/// A schema element's fields: id, type, and the value's bytes.
type Fields = Vec<(i16, u8, Vec<u8>)>;

/// The footer with each schema element's fields passed through `edit`.
fn rewrite_schema(footer: &[u8], mut edit: impl FnMut(&mut Fields) -> Option<()>) -> Option<Vec<u8>> {
    let mut t = Thrift { b: footer, at: 0 };
    let mut last = 0;
    loop {
        let (id, ty) = t.field(&mut last)??;
        if id != 2 || ty != 9 {
            t.skip(ty, true, 0)?;
            continue;
        }
        let x = t.byte()?;
        if x & 0x0f != 12 {
            return None;
        }
        let n = if x >> 4 == 15 { t.varint()? } else { u64::from(x >> 4) };
        let mut out = footer[..t.at].to_vec();
        for _ in 0..n {
            let mut fields = Fields::new();
            let mut last = 0;
            while let Some((id, ty)) = t.field(&mut last)? {
                let from = t.at;
                t.skip(ty, true, 1)?;
                fields.push((id, ty, footer.get(from..t.at)?.to_vec()));
            }
            edit(&mut fields)?;
            // Each field header in long form (its type, then its id), so
            // that fields can be dropped and added in any order.
            for (id, ty, v) in fields {
                out.push(ty);
                varint(&mut out, zigzag(i32::from(id)));
                out.extend_from_slice(&v);
            }
            out.push(0);
        }
        out.extend_from_slice(footer.get(t.at..)?);
        return Some(out);
    }
}

/// Whether a column chunk puts its dictionary page at byte 0, where the
/// file's magic number is (Dremio's parquet-mr does): arrow-rs would read
/// the chunk from there.
fn zero_dictionary_offset(meta: &ParquetMetaData) -> bool {
    meta.row_groups().iter().flat_map(|g| g.columns()).any(|c| c.dictionary_page_offset() == Some(0))
}

/// Each ColumnMetaData field's Thrift type, by its id.
fn column_meta_type(id: i16) -> Option<u8> {
    Some(match id {
        1 | 4 | 15 => 5,
        5..=7 | 9..=11 | 14 => 6,
        2 | 3 | 8 | 13 => 9,
        12 | 16 | 17 => 12,
        _ => return None,
    })
}

/// Copy the struct at `t` to `out`, each field header in long form,
/// without the ColumnMetaData fields (at `path` 4, 1, 3: row groups,
/// columns, meta_data) whose type is not Parquet's, or a
/// dictionary_page_offset of 0 (the chunk's first page is then at
/// data_page_offset, as for any chunk without the field); `dropped` counts them.
fn copy_struct(t: &mut Thrift<&[u8]>, out: &mut Vec<u8>, path: &mut Vec<i16>, dropped: &mut usize) -> Option<()> {
    const TO_META: [i16; 3] = [4, 1, 3];
    let mut last = 0;
    while let Some((id, ty)) = t.field(&mut last)? {
        let from = t.at;
        if path[..] == TO_META {
            let misfit = column_meta_type(id).is_some_and(|want| want != ty && !(want == 9 && ty == 10));
            t.skip(ty, true, path.len())?;
            let zero = (id, ty) == (11, 6) && t.b.get(from..t.at) == Some(&[0]);
            if misfit || zero {
                *dropped += 1;
                continue;
            }
            t.at = from;
        }
        out.push(ty);
        varint(out, zigzag(i32::from(id)));
        let inward = path.len() < TO_META.len() && TO_META[path.len()] == id;
        path.push(id);
        match ty {
            12 if inward => copy_struct(t, out, path, dropped)?,
            9 | 10 if inward => {
                let x = t.byte()?;
                let n = if x >> 4 == 15 { t.varint()? } else { u64::from(x >> 4) };
                out.extend_from_slice(t.b.get(from..t.at)?);
                for _ in 0..n {
                    if x & 0x0f == 12 {
                        copy_struct(t, out, path, dropped)?;
                    } else {
                        let at = t.at;
                        t.skip(x & 0x0f, false, path.len())?;
                        out.extend_from_slice(t.b.get(at..t.at)?);
                    }
                }
            }
            _ => {
                t.skip(ty, true, path.len())?;
                out.extend_from_slice(t.b.get(from..t.at)?);
            }
        }
        path.pop();
    }
    out.push(0);
    Some(())
}

/// The footer without ColumnMetaData fields of the wrong type or a
/// dictionary_page_offset of 0, if it had any.
fn drop_misfit_fields(footer: &[u8]) -> Option<Vec<u8>> {
    let (mut out, mut dropped) = (Vec::with_capacity(footer.len()), 0);
    copy_struct(&mut Thrift { b: footer, at: 0 }, &mut out, &mut Vec::new(), &mut dropped)?;
    (dropped > 0).then_some(out)
}

/// The first field of a logical type (a union): which type it is, and its bytes.
fn logical_of(v: &[u8]) -> Option<(i16, &[u8])> {
    let mut t = Thrift { b: v, at: 0 };
    let (id, ty) = t.field(&mut 0)??;
    let from = t.at;
    t.skip(ty, true, 1)?;
    Some((id, &v[from..t.at]))
}

/// The footer with each DECIMAL schema element given its precision (field
/// 8) and scale (field 7) from its logical type where it lacks them.
fn decimal_fields(footer: &[u8]) -> Option<Vec<u8>> {
    let mut added = false;
    let out = rewrite_schema(footer, |fields| {
        let Some((5, d)) = fields.iter().find(|f| (f.0, f.1) == (10, 12)).and_then(|f| logical_of(&f.2)) else {
            return Some(());
        };
        let mut t = Thrift { b: d, at: 0 };
        let (mut scale, mut precision, mut last) = (0, 0, 0);
        while let Some((id, ty)) = t.field(&mut last)? {
            match (id, ty) {
                (1, 5) => scale = t.i32()?,
                (2, 5) => precision = t.i32()?,
                _ => t.skip(ty, true, 2)?,
            }
        }
        for (k, v) in [(7, scale), (8, precision)] {
            if !fields.iter().any(|f| f.0 == k) {
                let mut b = Vec::new();
                varint(&mut b, zigzag(v));
                fields.push((k, 5, b));
                added = true;
            }
        }
        Some(())
    })?;
    added.then_some(out)
}

/// A schema element's name (field 4).
fn name_of(fields: &Fields) -> Option<&[u8]> {
    let (_, _, v) = fields.iter().find(|f| (f.0, f.1) == (4, 8))?;
    let mut t = Thrift { b: &v[..], at: 0 };
    let n = t.varint()? as usize;
    v.get(t.at..t.at + n)
}

/// The footer without the annotation (logical and converted types) of the
/// elements named `name` that have one whose place among them (from 0) is
/// in `which` (ascending), and how many such elements there are.
fn drop_annotation(footer: &[u8], name: &str, which: &[usize]) -> Option<(Vec<u8>, usize)> {
    let mut seen = 0;
    let out = rewrite_schema(footer, |fields| {
        if name_of(fields) == Some(name.as_bytes()) && fields.iter().any(|f| f.0 == 6 || f.0 == 10) {
            if which.binary_search(&seen).is_ok() {
                fields.retain(|f| f.0 != 6 && f.0 != 10);
            }
            seen += 1;
        }
        Some(())
    })?;
    Some((out, seen))
}

/// The footer without the annotations arrow-rs refused (error `e`) on
/// elements named `name`, keeping those of the same name it takes.
/// arrow-rs names only the first element it refuses, and several may give
/// the same error. A binary search finds a `k` where dropping the first
/// `k` elements' annotations changes the error and dropping the first
/// `k - 1` does not (not always the smallest such `k`: dropping one refused
/// element can bring out another's different error). If dropping the
/// `k`th alone changes the error, that is all; else each of the others is
/// put back unless that brings the error back. The caller reads the footer
/// again and mends whatever error is left.
fn drop_misfits(footer: &[u8], name: &str, e: &str, work: &mut Mending) -> Option<Vec<u8>> {
    // Each try rewrites the footer and decodes it, charged before both;
    // once the mending has spent all it may, every try fails at once.
    let fixed = |work: &mut Mending, which: &[usize]| {
        work.charge(footer.len())?;
        let (f, _) = drop_annotation(footer, name, which)?;
        match ParquetMetaDataReader::decode_metadata(&f) {
            Ok(_) => Some(f),
            Err(again) => (again.to_string() != e).then_some(f),
        }
    };
    let first = |k: usize| (0..k).collect::<Vec<usize>>();
    work.charge(footer.len())?;
    let (_, n) = drop_annotation(footer, name, &[])?;
    fixed(work, &first(n))?;
    // Dropping the first `lo` leaves the error; dropping the first `hi` changes it.
    let (mut lo, mut hi) = (0, n);
    while hi - lo > 1 {
        let mid = (lo + hi) / 2;
        if fixed(work, &first(mid)).is_some() {
            hi = mid;
        } else if work.spent() {
            return None;
        } else {
            lo = mid;
        }
    }
    if let Some(f) = fixed(work, &[hi - 1]) {
        return Some(f);
    }
    let mut which = first(hi);
    // Each put back reads the footer again: past a few dozen, all stay dropped.
    if hi > 64 {
        return fixed(work, &which);
    }
    for j in (0..hi - 1).rev() {
        let fewer: Vec<usize> = which.iter().copied().filter(|&x| x != j).collect();
        if fixed(work, &fewer).is_some() {
            which = fewer;
        } else if work.spent() {
            return None;
        }
    }
    fixed(work, &which)
}

/// The footer without logical types arrow-rs does not know (Parquet's
/// union ids 1 to 8 and 10 to 18 are the ones it knows).
fn drop_unknown_logical(footer: &[u8]) -> Option<Vec<u8>> {
    rewrite_schema(footer, |fields| {
        fields.retain(|(id, ty, v)| (*id, *ty) != (10, 12) || logical_of(v).is_some_and(|(k, _)| matches!(k, 1..=8 | 10..=18)));
        Some(())
    })
}

/// The footer without the text annotations (STRING, ENUM and JSON, as
/// logical or converted types), so that arrow-rs reads text as bytes.
/// With `all` false, only JSON's. A top-level BYTE_ARRAY's DECIMAL
/// annotation (and its scale and precision) goes too, unless it is
/// repeated, for `byte_decimals` to read (`arrow_meta` reads only those as
/// bytes).
fn drop_text(footer: &[u8], all: bool) -> Option<Vec<u8>> {
    // The children each open group has yet to give: the depth of the element.
    let mut open: Vec<i32> = Vec::new();
    rewrite_schema(footer, |fields| {
        let depth = open.len();
        if let Some(left) = open.last_mut() {
            *left -= 1;
        }
        let children = fields.iter().find(|f| (f.0, f.1) == (5, 5)).and_then(|(_, _, v)| Thrift { b: &v[..], at: 0 }.i32()).unwrap_or(0);
        if children > 0 {
            open.push(children);
        } else {
            while open.last() == Some(&0) {
                open.pop();
            }
        }
        let text = fields.iter().any(|(id, ty, v)| match (id, ty) {
            (10, 12) => logical_of(v).is_some_and(|(k, _)| k == 12 || (all && matches!(k, 1 | 4))),
            (6, 5) => Thrift { b: &v[..], at: 0 }.i32().is_some_and(|c| c == 19 || (all && matches!(c, 0 | 4))),
            _ => false,
        });
        let field = |id: i16| fields.iter().find(|f| (f.0, f.1) == (id, 5)).and_then(|(_, _, v)| Thrift { b: &v[..], at: 0 }.i32());
        // Top-level, BYTE_ARRAY, and not REPEATED (a list).
        let bytes = depth == 1 && field(1) == Some(6) && field(3) != Some(2);
        let decimal = bytes
            && fields.iter().any(|(id, ty, v)| match (id, ty) {
                (10, 12) => logical_of(v).is_some_and(|(k, _)| k == 5),
                (6, 5) => Thrift { b: &v[..], at: 0 }.i32() == Some(5),
                _ => false,
            });
        if text {
            fields.retain(|f| f.0 != 6 && f.0 != 10);
        }
        if decimal {
            fields.retain(|f| !matches!(f.0, 6 | 7 | 8 | 10));
        }
        Some(())
    })
}

// ---------------------------------------------------------------- JSON

fn string(o: &mut String, s: &str) {
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(o, "\\u{:04x}", c as u32);
            }
            c => o.push(c),
        }
    }
    o.push('"');
}

fn number(o: &mut String, x: f64) {
    if x.is_finite() {
        let _ = write!(o, "{x}");
    } else {
        o.push_str("null");
    }
}

fn hex(o: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    o.reserve(bytes.len() * 2 + 2);
    o.push('"');
    for b in bytes {
        o.push(DIGITS[usize::from(b >> 4)] as char);
        o.push(DIGITS[usize::from(b & 15)] as char);
    }
    o.push('"');
}

fn unit(u: &TimeUnit) -> &'static str {
    match u {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    }
}

/// A logical type as `[name, ...parameters]`.
fn logical(o: &mut String, l: &LogicalType) {
    match l {
        LogicalType::Decimal(d) => {
            let _ = write!(o, "[\"DECIMAL\",{},{}]", d.precision, d.scale);
        }
        LogicalType::Time(t) => {
            let _ = write!(o, "[\"TIME\",\"{}\",{}]", unit(&t.unit), t.is_adjusted_to_u_t_c);
        }
        LogicalType::Timestamp(t) => {
            let _ = write!(o, "[\"TIMESTAMP\",\"{}\",{}]", unit(&t.unit), t.is_adjusted_to_u_t_c);
        }
        LogicalType::Integer(i) => {
            let _ = write!(o, "[\"INT\",{},{}]", i.bit_width, i.is_signed);
        }
        other => {
            let name = format!("{other:?}");
            let name = name.split(|c: char| !c.is_alphanumeric() && c != '_').next().unwrap_or("");
            o.push('[');
            string(o, &name.to_uppercase());
            o.push(']');
        }
    }
}

fn codec(c: Compression) -> &'static str {
    match c {
        Compression::UNCOMPRESSED => "none",
        Compression::SNAPPY => "snappy",
        Compression::GZIP(_) => "gzip",
        Compression::LZO => "lzo",
        Compression::BROTLI(_) => "brotli",
        Compression::LZ4 => "lz4",
        Compression::ZSTD(_) => "zstd",
        Compression::LZ4_RAW => "lz4_raw",
    }
}

/// A statistic: a number, an INT64 as text, bytes as hex, or null.
fn stat(o: &mut String, s: &Statistics, max: bool) {
    macro_rules! pick {
        ($v:expr) => {
            if max {
                $v.max_opt()
            } else {
                $v.min_opt()
            }
        };
    }
    match s {
        Statistics::Boolean(v) => match pick!(v) {
            Some(b) => o.push_str(if *b { "1" } else { "0" }),
            None => o.push_str("null"),
        },
        Statistics::Int32(v) => match pick!(v) {
            Some(x) => number(o, *x as f64),
            None => o.push_str("null"),
        },
        Statistics::Int64(v) => match pick!(v) {
            Some(x) => {
                let _ = write!(o, "\"{x}\"");
            }
            None => o.push_str("null"),
        },
        Statistics::Float(v) => match pick!(v) {
            Some(x) => number(o, *x as f64),
            None => o.push_str("null"),
        },
        Statistics::Double(v) => match pick!(v) {
            Some(x) => number(o, *x),
            None => o.push_str("null"),
        },
        Statistics::ByteArray(v) => match pick!(v) {
            Some(x) => hex(o, x.data()),
            None => o.push_str("null"),
        },
        Statistics::FixedLenByteArray(v) => match pick!(v) {
            Some(x) => hex(o, x.data()),
            None => o.push_str("null"),
        },
        Statistics::Int96(_) => o.push_str("null"),
    }
}

/// `ARROW:schema`'s top-level fields: `[name, dictionary of text, zone]`,
/// or the reason it could not be read.
fn arrow_fields(o: &mut String, text: &str) {
    let fields = base64::engine::general_purpose::STANDARD.decode(text).map_err(|e| e.to_string()).and_then(|bytes| {
        let schema_of = |slice: &[u8]| {
            let message = arrow_ipc::root_as_message(slice).map_err(|e| e.to_string())?;
            let schema = message.header_as_schema().ok_or("the message is not a schema")?;
            arrow_ipc::convert::try_fb_to_schema(schema).map_err(|e| e.to_string())
        };
        if bytes.len() > 8 && bytes[..4] == [255; 4] {
            return schema_of(&bytes[8..]);
        }
        // As arrow-rs reads it, then as Arrow's legacy framing (a 4-byte
        // length and no continuation marker), which pyarrow writes with
        // `use_legacy_format=True` and reads.
        schema_of(&bytes).or_else(|e| {
            let len = bytes.get(..4).map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize);
            match len {
                Some(n) if n > 0 && n <= bytes.len() - 4 => schema_of(&bytes[4..4 + n]).map_err(|_| e),
                _ => Err(e),
            }
        })
    });
    match fields {
        Ok(schema) => {
            o.push('[');
            for (k, f) in schema.fields().iter().enumerate() {
                if k > 0 {
                    o.push(',');
                }
                o.push('[');
                string(o, f.name());
                let dictionary = matches!(f.data_type(), DataType::Dictionary(_, v) if matches!(**v, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
                let _ = write!(o, ",{dictionary},");
                match f.data_type() {
                    DataType::Timestamp(_, Some(z)) => string(o, z),
                    _ => o.push_str("null"),
                }
                o.push(']');
            }
            o.push(']');
        }
        Err(e) => string(o, &e),
    }
}

/// The footer as JSON: rows, writer, key-value entries, the top-level
/// fields with their leaf's types, `ARROW:schema`'s fields, and per row
/// group its rows and every leaf's chunk.
#[no_mangle]
pub extern "C" fn pq_meta() -> f64 {
    with_state(|state| {
        let meta = &state.meta;
        let fm = meta.file_metadata();
        let schema = fm.schema_descr();
        let mut o = String::from("{\"rows\":");
        number(&mut o, fm.num_rows() as f64);
        o.push_str(",\"createdBy\":");
        string(&mut o, fm.created_by().unwrap_or(""));
        o.push_str(",\"keyValue\":[");
        let mut arrow = None;
        for (k, kv) in fm.key_value_metadata().map_or(&[][..], |v| &v[..]).iter().enumerate() {
            if k > 0 {
                o.push(',');
            }
            o.push('[');
            string(&mut o, &kv.key);
            let _ = write!(o, ",{}]", kv.value.as_ref().map_or(0, String::len));
            if kv.key == "ARROW:schema" && arrow.is_none() {
                arrow = kv.value.as_deref();
            }
        }
        o.push_str("],\"ignored\":[");
        for (k, (name, why)) in state.ignored.iter().enumerate() {
            if k > 0 {
                o.push(',');
            }
            o.push('[');
            string(&mut o, name);
            o.push(',');
            string(&mut o, why);
            o.push(']');
        }
        // Whether chunks give offset indexes, and whether they were read (for tests).
        let declared = meta.row_groups().iter().flat_map(|g| g.columns()).any(|c| c.offset_index_offset().is_some());
        let _ = write!(o, "],\"offsetIndexes\":[{declared},{}", meta.page_index().is_some());
        o.push_str("],\"arrow\":");
        match arrow {
            Some(text) => arrow_fields(&mut o, text),
            None => o.push_str("null"),
        }
        // Each top-level field: name, nested, first leaf, logical type,
        // converted type, and (not nested) its physical type, length,
        // precision and scale.
        o.push_str(",\"fields\":[");
        let mut leaf = 0;
        for (k, field) in schema.root_schema().get_fields().iter().enumerate() {
            if k > 0 {
                o.push(',');
            }
            let first = leaf;
            while leaf < schema.num_columns() && schema.get_column_root_idx(leaf) == k {
                leaf += 1;
            }
            let info = field.get_basic_info();
            let nested = field.is_group() || info.repetition() == parquet::basic::Repetition::REPEATED;
            o.push('[');
            string(&mut o, field.name());
            let _ = write!(o, ",{nested},{first},");
            match info.logical_type_ref() {
                Some(l) => logical(&mut o, l),
                None => o.push_str("null"),
            }
            let _ = write!(o, ",\"{}\"", info.converted_type());
            if !nested {
                let c = schema.column(first);
                let _ = write!(o, ",\"{}\",{},{},{}", c.physical_type(), c.type_length(), c.type_precision(), c.type_scale());
            }
            o.push(']');
        }
        // Per row group: rows, then per leaf [codec, encodings, compressed,
        // uncompressed, dictionary page bytes, values, nulls, min, max,
        // whether min and max are the deprecated fields].
        o.push_str("],\"rowGroups\":[");
        for (g, rg) in meta.row_groups().iter().enumerate() {
            if g > 0 {
                o.push(',');
            }
            let _ = write!(o, "[{},[", rg.num_rows());
            for (k, c) in rg.columns().iter().enumerate() {
                if k > 0 {
                    o.push(',');
                }
                let _ = write!(o, "[\"{}\",[", codec(c.compression()));
                for (i, e) in c.encodings().enumerate() {
                    let _ = write!(o, "{}\"{e}\"", if i > 0 { "," } else { "" });
                }
                o.push_str("],");
                number(&mut o, c.compressed_size().max(0) as f64);
                o.push(',');
                number(&mut o, c.uncompressed_size().max(0) as f64);
                o.push(',');
                match c.dictionary_page_offset().filter(|&d| d > 0 && d < c.data_page_offset()) {
                    Some(d) => number(&mut o, (c.data_page_offset() - d) as f64),
                    None => o.push_str("null"),
                }
                o.push(',');
                number(&mut o, c.num_values() as f64);
                o.push(',');
                match c.statistics() {
                    Some(s) => {
                        match s.null_count_opt() {
                            Some(n) => number(&mut o, n as f64),
                            None => o.push_str("null"),
                        }
                        o.push(',');
                        stat(&mut o, s, false);
                        o.push(',');
                        stat(&mut o, s, true);
                        let _ = write!(o, ",{}", s.is_min_max_deprecated());
                    }
                    None => o.push_str("null,null,null,false"),
                }
                o.push(']');
            }
            o.push_str("]]");
        }
        o.push_str("]}");
        result(o.into_bytes());
        Ok(0.0)
    })
}

/// The raw value of key-value entry `k`.
#[no_mangle]
pub extern "C" fn pq_key_value(k: usize) -> f64 {
    with_state(|state| {
        let kv = state.meta.file_metadata().key_value_metadata().and_then(|v| v.get(k));
        result(kv.and_then(|kv| kv.value.clone()).unwrap_or_default().into_bytes());
        Ok(0.0)
    })
}

// ---------------------------------------------------------------- read

/// How a column reads (`pq_read`'s `modes`; 3 is bytes, read as text is).
const NUMBER: u8 = 0;
const BIGINT: u8 = 1;
const TEXT: u8 = 2;

/// The largest safe integer, as JavaScript's `Number.isSafeInteger` has it.
const SAFE: i128 = (1 << 53) - 1;

/// R's `NA_real_`, which `.a` to `.z` carry in bits 32 to 39.
const NA_BITS: u64 = 0x7ff0_0000_0000_07a2;

/// The missing code of a tagged NaN: 2 (`.a`) to 27 (`.z`), else 0.
fn tagged(v: f64) -> u8 {
    let bits = v.to_bits();
    let letter = (bits >> 32) as u8;
    if bits & !(0xff << 32) == NA_BITS && letter.is_ascii_lowercase() {
        letter - b'a' + 2
    } else {
        0
    }
}

struct Column<'a> {
    name: &'a str,
    /// The rows read, and how many of them came before this batch, for messages.
    ranges: &'a [(u64, u64)],
    at: usize,
}

impl Column<'_> {
    fn unsafe_integer(&self, v: i128, i: usize) -> Fail {
        Fail(-2.0, format!(
            "column \"{}\": the value {v} in row {} is beyond the safe integers a JavaScript number holds exactly; read with int64: \"bigint\" to keep every digit",
            self.name,
            file_row(self.ranges, self.at + i)
        ))
    }
}

/// The file row (from 0) of value `i` of a read of `ranges`.
fn file_row(ranges: &[(u64, u64)], mut i: usize) -> u64 {
    for &(start, count) in ranges {
        if (i as u64) < count {
            return start + i as u64;
        }
        i -= count as usize;
    }
    0
}

/// Numbers and missing codes: 1 (and NaN) for a null.
fn numbers<T: ArrowPrimitiveType>(a: &dyn Array, values: &mut Vec<f64>, codes: &mut Vec<u8>, f: impl Fn(T::Native) -> f64) {
    let a = a.as_primitive::<T>();
    let at = values.len();
    values.extend(a.values().iter().map(|v| f(*v)));
    codes.resize(at + a.len(), 0);
    if let Some(nulls) = a.nulls().filter(|n| n.null_count() > 0) {
        for i in (0..a.len()).filter(|&i| nulls.is_null(i)) {
            values[at + i] = f64::NAN;
            codes[at + i] = 1;
        }
    }
}

/// 64-bit integers as numbers, each checked to be a safe integer.
fn safe_numbers<T: ArrowPrimitiveType>(
    a: &dyn Array,
    values: &mut Vec<f64>,
    codes: &mut Vec<u8>,
    col: &Column,
    f: impl Fn(T::Native) -> i128,
) -> Result<(), Fail> {
    let at = values.len();
    numbers::<T>(a, values, codes, |v| f(v) as f64);
    // A double beyond ±(2^53 - 1) came from an integer beyond it.
    match (at..values.len()).find(|&i| codes[i] == 0 && values[i].abs() > SAFE as f64) {
        Some(i) => Err(col.unsafe_integer(f(a.as_primitive::<T>().value(i - at)), i - at)),
        None => Ok(()),
    }
}

fn bigints<T: ArrowPrimitiveType>(a: &dyn Array, values: &mut Vec<i64>, codes: &mut Vec<u8>, f: impl Fn(T::Native) -> i64) {
    let a = a.as_primitive::<T>();
    let at = values.len();
    values.extend(a.values().iter().map(|v| f(*v)));
    codes.resize(at + a.len(), 0);
    if let Some(nulls) = a.nulls().filter(|n| n.null_count() > 0) {
        for i in (0..a.len()).filter(|&i| nulls.is_null(i)) {
            values[at + i] = 0;
            codes[at + i] = 1;
        }
    }
}

fn pow10(scale: i8) -> f64 {
    10f64.powi(scale as i32)
}

/// Whether `v` has more than 15 significant digits (its trailing zeros
/// not counted): more than a double holds exactly.
fn too_precise(v: i256) -> bool {
    match v.to_i128() {
        Some(v) => {
            let mut m = v.unsigned_abs();
            while m != 0 && m % 10 == 0 {
                m /= 10;
            }
            m >= 1_000_000_000_000_000
        }
        None => v.to_string().trim_start_matches('-').trim_end_matches('0').len() > 15,
    }
}

/// Decimals of at most 15 digits as numbers. One with more digits than
/// its column declares, which a double may not hold, is an error, as in
/// 1.1.0: it read as a rounded number, and one beyond 128 bits wrapped
/// around (2^128 + 5 read as 5).
fn decimal_numbers<T: DecimalType>(
    a: &dyn Array,
    values: &mut Vec<f64>,
    codes: &mut Vec<u8>,
    col: &Column,
    scale: i8,
    wide: impl Fn(T::Native) -> i256,
) -> Result<(), Fail> {
    let at = values.len();
    let d = a.as_primitive::<T>();
    if let Some(i) = (0..d.len()).find(|&i| d.is_valid(i) && too_precise(wide(d.value(i)))) {
        return Err(Fail(-4.0, format!(
            "column \"{}\": the value {} in row {} has more than 15 significant digits, which a double cannot hold exactly; read the column as text to keep every digit",
            col.name,
            d.value_as_string(i),
            file_row(col.ranges, col.at + i) + 1
        )));
    }
    numbers::<T>(a, values, codes, |v| {
        let v = wide(v);
        // Beyond 128 bits (at most 15 digits, then zeros): through text, rounded once.
        v.to_i128().map_or_else(|| v.to_string().parse::<f64>().unwrap_or(f64::NAN), |v| v as f64) / pow10(scale)
    });
    debug_assert_eq!(values.len(), at + d.len());
    Ok(())
}

fn add_numbers(a: &dyn Array, values: &mut Vec<f64>, codes: &mut Vec<u8>, col: &Column) -> Result<(), Fail> {
    match a.data_type() {
        DataType::Float64 => {
            let at = values.len();
            numbers::<Float64Type>(a, values, codes, |v| v);
            for i in at..values.len() {
                if codes[i] == 0 && values[i].is_nan() {
                    codes[i] = tagged(values[i]);
                    if codes[i] != 0 {
                        values[i] = f64::NAN;
                    }
                }
            }
        }
        DataType::Float32 => numbers::<Float32Type>(a, values, codes, f64::from),
        DataType::Float16 => numbers::<Float16Type>(a, values, codes, |v| v.to_f64()),
        // A column of nulls only (pyarrow's `null` type): every row is `.`.
        DataType::Null => {
            values.resize(values.len() + a.len(), f64::NAN);
            codes.resize(codes.len() + a.len(), 1);
        }
        DataType::Boolean => {
            let a = a.as_boolean();
            for i in 0..a.len() {
                let null = a.is_null(i);
                values.push(if null { f64::NAN } else { f64::from(u8::from(a.value(i))) });
                codes.push(u8::from(null));
            }
        }
        DataType::Int8 => numbers::<Int8Type>(a, values, codes, f64::from),
        DataType::Int16 => numbers::<Int16Type>(a, values, codes, f64::from),
        DataType::Int32 => numbers::<Int32Type>(a, values, codes, f64::from),
        DataType::UInt8 => numbers::<UInt8Type>(a, values, codes, f64::from),
        DataType::UInt16 => numbers::<UInt16Type>(a, values, codes, f64::from),
        DataType::UInt32 => numbers::<UInt32Type>(a, values, codes, f64::from),
        DataType::Date32 => numbers::<Date32Type>(a, values, codes, f64::from),
        DataType::Time32(_) => numbers::<Time32MillisecondType>(a, values, codes, f64::from),
        DataType::Decimal32(_, s) => decimal_numbers::<Decimal32Type>(a, values, codes, col, *s, |v| i256::from_i128(v.into()))?,
        DataType::Decimal64(_, s) => decimal_numbers::<Decimal64Type>(a, values, codes, col, *s, |v| i256::from_i128(v.into()))?,
        DataType::Decimal128(_, s) => decimal_numbers::<Decimal128Type>(a, values, codes, col, *s, i256::from_i128)?,
        // Up to 15 digits in more than 16 bytes, which arrow-rs reads as 256 bits.
        DataType::Decimal256(_, s) => decimal_numbers::<Decimal256Type>(a, values, codes, col, *s, |v| v)?,
        DataType::Int64 => safe_numbers::<Int64Type>(a, values, codes, col, i128::from)?,
        DataType::UInt64 => safe_numbers::<UInt64Type>(a, values, codes, col, i128::from)?,
        DataType::Time64(ArrowUnit::Microsecond) => safe_numbers::<Time64MicrosecondType>(a, values, codes, col, i128::from)?,
        DataType::Time64(_) => safe_numbers::<Time64NanosecondType>(a, values, codes, col, i128::from)?,
        DataType::Timestamp(ArrowUnit::Second, _) => safe_numbers::<TimestampSecondType>(a, values, codes, col, i128::from)?,
        DataType::Timestamp(ArrowUnit::Millisecond, _) => safe_numbers::<TimestampMillisecondType>(a, values, codes, col, i128::from)?,
        DataType::Timestamp(ArrowUnit::Microsecond, _) => safe_numbers::<TimestampMicrosecondType>(a, values, codes, col, i128::from)?,
        DataType::Timestamp(ArrowUnit::Nanosecond, _) => safe_numbers::<TimestampNanosecondType>(a, values, codes, col, i128::from)?,
        t => return Err(Fail(-2.0, format!("column \"{}\": {t} is not read as numbers", col.name))),
    }
    Ok(())
}

fn add_bigints(a: &dyn Array, values: &mut Vec<i64>, codes: &mut Vec<u8>, col: &Column) -> Result<(), Fail> {
    match a.data_type() {
        DataType::Int64 => bigints::<Int64Type>(a, values, codes, |v| v),
        DataType::UInt64 => bigints::<UInt64Type>(a, values, codes, |v| v as i64),
        DataType::Time64(ArrowUnit::Microsecond) => bigints::<Time64MicrosecondType>(a, values, codes, |v| v),
        DataType::Time64(_) => bigints::<Time64NanosecondType>(a, values, codes, |v| v),
        DataType::Timestamp(ArrowUnit::Second, _) => bigints::<TimestampSecondType>(a, values, codes, |v| v),
        DataType::Timestamp(ArrowUnit::Millisecond, _) => bigints::<TimestampMillisecondType>(a, values, codes, |v| v),
        DataType::Timestamp(ArrowUnit::Microsecond, _) => bigints::<TimestampMicrosecondType>(a, values, codes, |v| v),
        DataType::Timestamp(ArrowUnit::Nanosecond, _) => bigints::<TimestampNanosecondType>(a, values, codes, |v| v),
        // A column of nulls only: every row is `.`.
        DataType::Null => {
            values.resize(values.len() + a.len(), 0);
            codes.resize(codes.len() + a.len(), 1);
        }
        t => return Err(Fail(-2.0, format!("column \"{}\": {t} is not read as 64-bit integers", col.name))),
    }
    Ok(())
}

fn add_bytes(
    a: &dyn Array,
    bytes: &mut Vec<u8>,
    ends: &mut Vec<u32>,
    missing: &mut Vec<u8>,
    codes: &mut Option<Vec<u32>>,
    text: bool,
    col: &Column,
) -> Result<(), Fail> {
    // Text: each value not UTF-8 (read as bytes: see `State::lossy` and
    // `arrow_meta`) is mended, its bad bytes each replaced by U+FFFD.
    let put = |bytes: &mut Vec<u8>, v: &[u8]| match text.then(|| String::from_utf8_lossy(v)) {
        Some(std::borrow::Cow::Owned(s)) => bytes.extend_from_slice(s.as_bytes()),
        _ => bytes.extend_from_slice(v),
    };
    if let Some(d) = a.as_dictionary_opt::<Int32Type>() {
        // Each value the rows use once, however often they use it.
        let values = d.values().as_ref();
        let value = |k: usize| -> Result<&[u8], Fail> {
            Ok(match values.data_type() {
                DataType::Utf8 => utf8_bytes(values.as_string::<i32>(), k),
                DataType::Binary => values.as_binary::<i32>().value(k),
                t => return Err(Fail(-2.0, format!("column \"{}\": a dictionary of {t} is not read as text", col.name))),
            })
        };
        // Each dictionary code's code here, in a list as long as the
        // dictionary, or (a dictionary larger than the batch, as one kept
        // from an earlier call of a read is) in a map as long as the batch.
        let small = values.len() <= 2 * d.len();
        let mut list = if small { vec![u32::MAX; values.len()] } else { Vec::new() };
        let mut map = std::collections::HashMap::new();
        let codes = codes.get_or_insert_with(Vec::new);
        for k in d.keys().iter() {
            codes.push(match k {
                None => u32::MAX,
                Some(k) => {
                    let k = k as usize;
                    let slot = if small { &mut list[k] } else { map.entry(k).or_insert(u32::MAX) };
                    if *slot == u32::MAX {
                        *slot = ends.len() as u32;
                        put(bytes, value(k)?);
                        ends.push(bytes.len() as u32);
                    }
                    *slot
                }
            });
        }
        return Ok(());
    }
    let mut push = |v: Option<&[u8]>| {
        if let Some(v) = v {
            put(bytes, v);
        }
        missing.push(v.is_none() as u8);
        ends.push(bytes.len() as u32);
    };
    match a.data_type() {
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            (0..s.len()).for_each(|i| push((!s.is_null(i)).then(|| utf8_bytes(s, i))))
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            (0..s.len()).for_each(|i| push((!s.is_null(i)).then(|| utf8_bytes(s, i))))
        }
        // A column of nulls only (Parquet's UNKNOWN): every row is null.
        DataType::Null => (0..a.len()).for_each(|_| push(None)),
        DataType::Utf8View => a.as_string_view().iter().for_each(|v| push(v.map(str::as_bytes))),
        DataType::Binary => a.as_binary::<i32>().iter().for_each(&mut push),
        DataType::LargeBinary => a.as_binary::<i64>().iter().for_each(&mut push),
        DataType::BinaryView => a.as_binary_view().iter().for_each(&mut push),
        DataType::FixedSizeBinary(_) => a.as_fixed_size_binary().iter().for_each(&mut push),
        // A DECIMAL with more digits than a double holds: every digit, as text.
        DataType::Decimal32(..) => decimals::<Decimal32Type>(a, &mut push),
        DataType::Decimal64(..) => decimals::<Decimal64Type>(a, &mut push),
        DataType::Decimal128(..) => decimals::<Decimal128Type>(a, &mut push),
        DataType::Decimal256(..) => decimals::<Decimal256Type>(a, &mut push),
        t => return Err(Fail(-2.0, format!("column \"{}\": {t} is not read as text", col.name))),
    }
    if bytes.len() > u32::MAX as usize {
        return Err(Fail(-2.0, format!("column \"{}\": the text read is more than 4 GiB", col.name)));
    }
    Ok(())
}

/// Value `i`'s bytes, not taken as a `str`: arrow-rs does not check that
/// a JSON column is UTF-8.
fn utf8_bytes<O: arrow_array::OffsetSizeTrait>(s: &arrow_array::GenericStringArray<O>, i: usize) -> &[u8] {
    let o = s.value_offsets();
    &s.values()[o[i].as_usize()..o[i + 1].as_usize()]
}

/// Each decimal as text, with every digit (arrow-rs's `value_as_string`).
fn decimals<T: DecimalType>(a: &dyn Array, push: &mut impl FnMut(Option<&[u8]>)) {
    let a = a.as_primitive::<T>();
    for i in 0..a.len() {
        if a.is_null(i) {
            push(None);
        } else {
            push(Some(a.value_as_string(i).as_bytes()));
        }
    }
}

/// Text's end offsets in UTF-16 units; `None` when they are its byte offsets (ASCII).
fn utf16_ends(bytes: &[u8], ends: &[u32]) -> Option<Vec<u32>> {
    if bytes.is_ascii() {
        return None;
    }
    let mut out = Vec::with_capacity(ends.len());
    let (mut from, mut units) = (0usize, 0u32);
    for &e in ends {
        units += String::from_utf8_lossy(&bytes[from..e as usize]).encode_utf16().count() as u32;
        out.push(units);
        from = e as usize;
    }
    Some(out)
}

/// The row groups that hold any of `ranges` ([start, count], ascending and
/// apart), and the rows to select from each.
fn selection(meta: &ParquetMetaData, ranges: &[(u64, u64)]) -> (Vec<usize>, Vec<RowSelector>) {
    let (mut groups, mut select) = (Vec::new(), Vec::new());
    let mut first = 0u64;
    // The first range that may reach the current row group.
    let mut next = 0;
    for (g, rg) in meta.row_groups().iter().enumerate() {
        let n = rg.num_rows().max(0) as u64;
        let (a, b) = (first, first + n);
        first = b;
        while next < ranges.len() && ranges[next].0 + ranges[next].1 <= a {
            next += 1;
        }
        if next == ranges.len() {
            break;
        }
        let mut at = a;
        for &(start, count) in &ranges[next..] {
            if start >= b {
                break;
            }
            let (s, e) = (start.max(a), (start + count).min(b));
            if s >= e {
                continue;
            }
            if at == a {
                groups.push(g);
            }
            if s > at {
                select.push(RowSelector::skip((s - at) as usize));
            }
            select.push(RowSelector::select((e - s) as usize));
            at = e;
        }
        if at > a && at < b {
            select.push(RowSelector::skip((b - at) as usize));
        }
    }
    (groups, select)
}

/// How arrow-rs is to read the file: the Parquet types alone
/// (ARROW:schema could change units), with text stored as a dictionary in
/// every row group read as one, so that each distinct value is copied out
/// once; when `state.lossy`, text is read as bytes. JSON is always read as
/// bytes: arrow-rs does not check that it is UTF-8, so a Utf8 array of it
/// could hold bytes that are not.
fn arrow_meta(state: &State) -> Result<ArrowReaderMetadata, String> {
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let plain = ArrowReaderMetadata::try_new(state.meta.clone(), options.clone()).map_err(|e| e.to_string())?;
    let roots = state.meta.file_metadata().schema_descr().root_schema().get_fields();
    let json = |k: usize| {
        let info = roots[k].get_basic_info();
        roots[k].is_primitive()
            && (matches!(info.logical_type_ref(), Some(LogicalType::Json)) || info.converted_type() == parquet::basic::ConvertedType::JSON)
    };
    let bytes = (0..roots.len()).any(|k| json(k) || byte_decimal_scale(&state.meta, k).is_some());
    let meta = if state.lossy || bytes {
        let footer = match &state.footer {
            Some(f) => f.clone(),
            None => footer_bytes(&state.file)?,
        };
        let footer = drop_text(&footer, state.lossy).ok_or("the footer could not be read again")?;
        let bare = ParquetMetaDataReader::decode_metadata(&footer).map_err(|e| e.to_string())?;
        let index = ParquetMetaDataBuilder::from(state.meta.as_ref().clone()).take_page_index();
        Arc::new(true_rows(ParquetMetaDataBuilder::from(bare).set_page_index(index).build()))
    } else {
        state.meta.clone()
    };
    let descr = state.meta.file_metadata().schema_descr();
    // Each root's first leaf, found in one pass.
    let mut first_leaf = vec![None; roots.len()];
    for l in (0..descr.num_columns()).rev() {
        first_leaf[descr.get_column_root_idx(l)] = Some(l);
    }
    let coded = |root: usize| {
        first_leaf[root].is_some_and(|l| state.meta.row_groups().iter().all(|g| g.column(l).dictionary_page_offset().is_some()))
    };
    let fields: Vec<_> = plain
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(k, f)| match f.data_type() {
            DataType::Utf8 => {
                let text = if state.lossy || json(k) { DataType::Binary } else { DataType::Utf8 };
                let t = if coded(k) { DataType::Dictionary(Box::new(DataType::Int32), Box::new(text.clone())) } else { text };
                Arc::new(f.as_ref().clone().with_data_type(t))
            }
            // A BYTE_ARRAY DECIMAL as bytes, made decimals by `byte_decimals`:
            // arrow-rs stopped (a panic) on a value of more bytes than its
            // decimal type, though 5 in 20 bytes is still 5.
            DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..)
                if physical(&state.meta, k) == Some(parquet::basic::Type::BYTE_ARRAY) =>
            {
                Arc::new(f.as_ref().clone().with_data_type(DataType::Binary))
            }
            _ => f.clone(),
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    ArrowReaderMetadata::try_new(meta, options.with_schema(schema)).map_err(|e| e.to_string())
}

/// The scale of top-level field `k` when it is a BYTE_ARRAY DECIMAL, which
/// `arrow_meta` has arrow-rs read as bytes.
fn byte_decimal_scale(meta: &ParquetMetaData, k: usize) -> Option<i8> {
    if physical(meta, k) != Some(parquet::basic::Type::BYTE_ARRAY) {
        return None;
    }
    let field = &meta.file_metadata().schema_descr().root_schema().get_fields()[k];
    let info = field.get_basic_info();
    // A repeated one is a list, which arrow-rs reads as one.
    if info.repetition() == parquet::basic::Repetition::REPEATED {
        return None;
    }
    match info.logical_type_ref() {
        Some(LogicalType::Decimal(d)) => Some(d.scale as i8),
        None if info.converted_type() == parquet::basic::ConvertedType::DECIMAL => Some(field.get_scale() as i8),
        _ => None,
    }
}

/// A BYTE_ARRAY DECIMAL's values, big-endian two's complement of 1 to 32
/// bytes each (as 1.1.0 reads them), as 256-bit decimals.
fn byte_decimals(a: &dyn Array, scale: i8, col: &Column) -> Result<arrow_array::Decimal256Array, Fail> {
    let b = a.as_binary::<i32>();
    let mut out = Vec::with_capacity(b.len());
    for i in 0..b.len() {
        let v = b.value(i);
        if b.is_null(i) {
            out.push(i256::ZERO);
            continue;
        }
        if v.is_empty() || v.len() > 32 {
            return Err(Fail(
                -1.0,
                format!(
                    "column \"{}\", row {}: a DECIMAL value of {} bytes; it must take 1 to 32",
                    col.name,
                    file_row(col.ranges, col.at + i) + 1,
                    v.len()
                ),
            ));
        }
        let mut be = if v[0] & 0x80 != 0 { [0xff; 32] } else { [0; 32] };
        be[32 - v.len()..].copy_from_slice(v);
        out.push(i256::from_be_bytes(be));
    }
    arrow_array::Decimal256Array::new(out.into(), b.nulls().cloned())
        .with_precision_and_scale(arrow_schema::DECIMAL256_MAX_PRECISION, scale)
        .map_err(|e| Fail(-1.0, format!("column \"{}\": {e}", col.name)))
}

/// Rows per batch, at most: what a batch gives back allows more work (see
/// `Work`), so a batch is kept to about `BATCH_BYTES` of values, as the
/// footer gives their sizes, for its work to stay well within `WORK_FLOOR`
/// before it is counted.
const BATCH: u64 = 1 << 16;
const BATCH_BYTES: u64 = 16 << 20;

/// Rows per batch for a read of the top-level `fields` in row groups `groups`.
fn batch_rows(meta: &ParquetMetaData, fields: &[usize], groups: &[usize]) -> u64 {
    let descr = meta.file_metadata().schema_descr();
    let mut per_row = 0u64;
    for leaf in (0..descr.num_columns()).filter(|&l| fields.binary_search(&descr.get_column_root_idx(l)).is_ok()) {
        let widest = groups
            .iter()
            .map(|&g| {
                let rg = meta.row_group(g);
                rg.column(leaf).uncompressed_size().max(0) as u64 / rg.num_rows().max(1) as u64
            })
            .max()
            .unwrap_or(0);
        per_row = per_row.saturating_add(widest);
    }
    (BATCH_BYTES / per_row.max(1)).clamp(1, BATCH)
}

/// `ranges` with those that meet joined.
fn joined(ranges: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for &(start, count) in ranges {
        match out.last_mut() {
            Some(last) if last.0 + last.1 == start => last.1 += count,
            _ => out.push((start, count)),
        }
    }
    out
}

/// Whether the rows of `ranges` are the first of `rest`'s.
fn begins(rest: &[(u64, u64)], ranges: &[(u64, u64)]) -> bool {
    let (rest, ranges) = (joined(rest), joined(ranges));
    rest.len() >= ranges.len()
        && ranges.iter().zip(&rest).enumerate().all(|(i, (r, p))| r.0 == p.0 && (r.1 == p.1 || (i + 1 == ranges.len() && r.1 < p.1)))
}

/// The plan's rows from row `at` of them on.
fn plan_from(plan: &[(u64, u64)], mut at: u64) -> Vec<(u64, u64)> {
    let mut rest = Vec::new();
    for &(start, count) in plan {
        if at >= count {
            at -= count;
        } else {
            rest.push((start + at, count - at));
            at = 0;
        }
    }
    rest
}

/// Read the rows of `ranges` ([start, count], ascending and apart) of the
/// top-level `fields`, each as `modes` says, in one pass, so that a page is
/// decompressed once however many of its rows are asked for. `ranges` are
/// the plan's rows from row `at` of them on, and arrow-rs's reader of the
/// plan goes on from the last call's when that call ended at `at`.
fn read(state: &mut State, fields: &[usize], modes: &[u8], ranges: &[(u64, u64)], at: u64) -> Result<Vec<Out>, Fail> {
    let count: u64 = ranges.iter().map(|r| r.1).sum();
    if state.arrow.is_none() {
        state.arrow = Some(arrow_meta(state)?);
    }
    let arrow = state.arrow.clone().expect("set above");
    let meta = state.meta.clone();
    let schema = meta.file_metadata().schema_descr();
    let names: Vec<&str> = fields.iter().map(|&f| schema.root_schema().get_fields()[f].name()).collect();
    let mut outs: Vec<Out> = modes
        .iter()
        .map(|&m| match m {
            NUMBER => Out::Number { values: Vec::with_capacity(count as usize), codes: Vec::with_capacity(count as usize) },
            BIGINT => Out::BigInt { values: Vec::with_capacity(count as usize), codes: Vec::with_capacity(count as usize) },
            _ => Out::Text { bytes: Vec::new(), ends: Vec::new(), missing: Vec::new(), utf16: None, codes: None },
        })
        .collect();
    if selection(&meta, ranges).0.is_empty() || count == 0 {
        return Ok(outs);
    }
    let text = |outs: &[Out]| outs.iter().map(|o| if let Out::Text { bytes, .. } = o { bytes.len() as u64 } else { 0 }).sum::<u64>();
    let scales: Vec<Option<i8>> = fields.iter().map(|&f| byte_decimal_scale(&meta, f)).collect();
    let plan = std::mem::take(&mut state.plan);
    let got = stream_rows(&mut state.stream, state.file, arrow, &meta, &plan, fields, modes, ranges, at, |batch, got| {
        let before = text(&outs);
        for (k, out) in outs.iter_mut().enumerate() {
            let col = Column { name: names[k], ranges, at: got };
            let decimals = scales[k].map(|s| byte_decimals(batch.column(k).as_ref(), s, &col)).transpose()?;
            let a = decimals.as_ref().map_or(batch.column(k).as_ref(), |d| d as &dyn Array);
            match out {
                Out::Number { values, codes } => add_numbers(a, values, codes, &col)?,
                Out::BigInt { values, codes } => add_bigints(a, values, codes, &col)?,
                Out::Text { bytes, ends, missing, codes, .. } => add_bytes(a, bytes, ends, missing, codes, modes[k] == TEXT, &col)?,
            }
        }
        Work::allow((text(&outs) - before).saturating_mul(WORK_PER_TEXT));
        Ok(())
    });
    let checked = got.and_then(|got| {
        if got as u64 != count {
            return Err(Fail(
                -1.0,
                format!("the file holds {got} of the {count} rows asked for: its pages hold fewer values than its footer says"),
            ));
        }
        check_int96(state, &plan, fields, &names, &outs, ranges, at)
    });
    state.plan = plan;
    checked?;
    Ok(outs)
}

/// Give `each` the next `ranges`' rows (the plan's from row `at` of them on)
/// of the top-level `fields` (`key` telling reads of them apart), batch by
/// batch with the rows given before it, from the reader in `slot` when it
/// goes on from there, else from a new one; the rows given.
#[allow(clippy::too_many_arguments)]
fn stream_rows(
    slot: &mut Option<Stream>,
    file: Host,
    arrow: ArrowReaderMetadata,
    meta: &ParquetMetaData,
    plan: &[(u64, u64)],
    fields: &[usize],
    key: &[u8],
    ranges: &[(u64, u64)],
    at: u64,
    mut each: impl FnMut(&arrow_array::RecordBatch, usize) -> Result<(), Fail>,
) -> Result<usize, Fail> {
    let count: u64 = ranges.iter().map(|r| r.1).sum();
    if !slot.as_ref().is_some_and(|s| s.done == Some(at) && at + count <= s.end && s.fields == fields && s.modes == key) {
        *slot = None;
        // The plan from `at` on, when it begins with `ranges` (as each call
        // of a read's does), to the end of the row group this call is in (so
        // that a batch's size is chosen for each, as for a call); else
        // `ranges` alone, in a reader no call goes on from.
        // A call of rows in more than one row group has a reader of its own.
        let mut end = 0u64;
        for g in meta.row_groups() {
            end += g.num_rows().max(0) as u64;
            if end > ranges[0].0 {
                break;
            }
        }
        let mut rest = plan_from(plan, at);
        let planned = ranges.last().is_some_and(|r| r.0 + r.1 <= end) && begins(&rest, ranges);
        if planned {
            rest.retain(|r| r.0 < end);
            if let Some(r) = rest.last_mut() {
                r.1 = r.1.min(end - r.0);
            }
        } else {
            rest = ranges.to_vec();
        }
        let (groups, select) = selection(meta, &rest);
        let total: u64 = rest.iter().map(|r| r.1).sum();
        let batch = batch_rows(meta, fields, &groups).min(total);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, arrow)
            .with_projection(ProjectionMask::roots(meta.file_metadata().schema_descr(), fields.iter().copied()))
            .with_row_groups(groups)
            .with_row_selection(RowSelection::from(select))
            .with_batch_size(batch as usize)
            // Skip the rows between those asked for: a mask would decode them.
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .build()
            .map_err(|e| e.to_string())?;
        let end = at + total;
        *slot = Some(Stream { fields: fields.to_vec(), modes: key.to_vec(), done: planned.then_some(at), end, reader, pending: None });
    }
    let stream = slot.as_mut().expect("set above");
    let mut got = 0usize;
    while (got as u64) < count {
        let batch = match stream.pending.take() {
            Some(b) => b,
            None => match stream.reader.next() {
                Some(b) => b.map_err(|e| e.to_string())?,
                None => break,
            },
        };
        // The rows past this call's go to the next call.
        let need = (count as usize - got).min(batch.num_rows());
        if need < batch.num_rows() {
            stream.pending = Some(batch.slice(need, batch.num_rows() - need));
        }
        each(&batch.slice(0, need), got)?;
        got += need;
    }
    stream.done = stream.done.map(|d| d + got as u64);
    Ok(got)
}

/// The top-level field `k`'s physical type, unless it is a group.
fn physical(meta: &ParquetMetaData, k: usize) -> Option<parquet::basic::Type> {
    let field = &meta.file_metadata().schema_descr().root_schema().get_fields()[k];
    field.is_primitive().then(|| field.get_physical_type())
}

/// An error for the first INT96 value read that nanoseconds since 1970 do
/// not hold (before 1677 or after 2262, as Spark writes 9999-12-31):
/// arrow-rs wraps those around. The INT96 columns are read again in
/// seconds, which hold them, and compared.
fn check_int96(
    state: &mut State,
    plan: &[(u64, u64)],
    fields: &[usize],
    names: &[&str],
    outs: &[Out],
    ranges: &[(u64, u64)],
    at: u64,
) -> Result<(), Fail> {
    let int96: Vec<usize> = (0..fields.len()).filter(|&k| physical(&state.meta, fields[k]) == Some(parquet::basic::Type::INT96)).collect();
    if int96.is_empty() {
        return Ok(());
    }
    if state.seconds.is_none() {
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let plain = ArrowReaderMetadata::try_new(state.meta.clone(), options.clone()).map_err(|e| e.to_string())?;
        let schema: Vec<_> = plain
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(k, f)| match physical(&state.meta, k) {
                // Only a timestamp: a repeated INT96 field is a list, which
                // this schema could not give it, and is not read here.
                Some(parquet::basic::Type::INT96) if matches!(f.data_type(), DataType::Timestamp(..)) => {
                    Arc::new(f.as_ref().clone().with_data_type(DataType::Timestamp(ArrowUnit::Second, None)))
                }
                _ => f.clone(),
            })
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(schema));
        state.seconds = Some(ArrowReaderMetadata::try_new(state.meta.clone(), options.with_schema(schema)).map_err(|e| e.to_string())?);
    }
    let seconds = state.seconds.clone().expect("set above");
    let meta = state.meta.clone();
    let columns: Vec<usize> = int96.iter().map(|&k| fields[k]).collect();
    let _reading = SecondsReading::start();
    stream_rows(&mut state.seconds_stream, state.file, seconds, &meta, plan, &columns, &[], ranges, at, |batch, at| {
        for (j, &k) in int96.iter().enumerate() {
            let s = batch.column(j).as_primitive::<TimestampSecondType>();
            for i in 0..s.len() {
                let ns = match &outs[k] {
                    Out::BigInt { values, codes } if codes[at + i] == 0 => i128::from(values[at + i]),
                    Out::Number { values, codes } if codes[at + i] == 0 => values[at + i] as i128,
                    _ => continue,
                };
                if ns.div_euclid(1_000_000_000) != i128::from(s.value(i)) {
                    return Err(Fail(-2.0, format!(
                        "column \"{}\": the INT96 timestamp in row {} is {} seconds from 1970, more than nanoseconds since 1970 hold (the years 1677 to 2262)",
                        names[k],
                        file_row(ranges, at + i) + 1,
                        s.value(i)
                    )));
                }
            }
        }
        Ok(())
    })?;
    Ok(())
}

/// Read the rows of `r` ranges, each a start and a count at `ranges`
/// (ascending and apart), of the `n` top-level fields at `fields`
/// (ascending, each once), each as `modes` says; then `pq_directory` says
/// where each one's buffers are, the ranges' rows end to end. Returns 0, or
/// -1 with the error's message as the result.
///
/// # Safety
/// `fields` and `modes` hold `n` values each, `ranges` `2 * r` little-endian f64s.
#[no_mangle]
pub unsafe extern "C" fn pq_read(fields: *const u32, modes: *const u8, n: usize, ranges: *const u8, r: usize, at: f64) -> f64 {
    let fields: Vec<usize> = std::slice::from_raw_parts(fields, n).iter().map(|&f| f as usize).collect();
    let modes = std::slice::from_raw_parts(modes, n).to_vec();
    // Little-endian f64s, read bytewise: the buffer need not be aligned.
    let f = |b: &[u8]| f64::from_le_bytes(b.try_into().expect("8 bytes")) as u64;
    let ranges: Vec<(u64, u64)> = std::slice::from_raw_parts(ranges, 16 * r).chunks(16).map(|p| (f(&p[..8]), f(&p[8..]))).collect();
    let values = ranges.iter().map(|r| r.1).sum::<u64>().saturating_mul(n as u64);
    with_state(|state| {
        state.outs.clear();
        state.directory.clear();
        let meter = Meter::start(values);
        let at = at as u64;
        let mut outs = match read(state, &fields, &modes, &ranges, at) {
            // Text that is not UTF-8: from now on, text is read as bytes and
            // each value that is not UTF-8 mended.
            Err(Fail(_, e)) if !state.lossy && e.contains("non UTF-8") => {
                state.lossy = true;
                state.arrow = None;
                state.stream = None;
                state.seconds_stream = None;
                read(state, &fields, &modes, &ranges, at)
            }
            r => r,
        }
        // A reader that failed is not gone on from.
        .inspect_err(|_| {
            state.stream = None;
            state.seconds_stream = None;
        })?;
        drop(meter);
        // The directory: per column, its kind and five (pointer, length)
        // pairs; lengths count elements.
        let p = |v: *const u8| v as usize as u32;
        for (k, out) in outs.iter_mut().enumerate() {
            let mut d = [0u32; 11];
            match out {
                Out::Number { values, codes } => {
                    d[1..5].copy_from_slice(&[p(values.as_ptr().cast()), values.len() as u32, p(codes.as_ptr()), codes.len() as u32])
                }
                Out::BigInt { values, codes } => {
                    d[1..5].copy_from_slice(&[p(values.as_ptr().cast()), values.len() as u32, p(codes.as_ptr()), codes.len() as u32])
                }
                Out::Text { bytes, ends, missing, utf16, codes } => {
                    if modes[k] == TEXT {
                        *utf16 = utf16_ends(bytes, ends);
                    }
                    let (up, ul) = utf16.as_ref().map_or((0, 0), |u| (p(u.as_ptr().cast()), u.len() as u32));
                    let (cp, cl) = codes.as_ref().map_or((0, 0), |c| (p(c.as_ptr().cast()), c.len() as u32));
                    d[1..11].copy_from_slice(&[
                        p(bytes.as_ptr()),
                        bytes.len() as u32,
                        p(ends.as_ptr().cast()),
                        ends.len() as u32,
                        p(missing.as_ptr()),
                        missing.len() as u32,
                        up,
                        ul,
                        cp,
                        cl,
                    ]);
                    if codes.is_some() {
                        d[0] = 4;
                    }
                }
            }
            d[0] = d[0].max(u32::from(modes[k]));
            state.directory.extend_from_slice(&d);
        }
        state.outs = outs;
        Ok(0.0)
    })
}

/// The rows of the read to come, `r` ranges at `ranges` as `pq_read` takes
/// them, which its calls then ask for in order (`at` each call's first row
/// of them); `r` = 0 when the read is done. Either way, the reader the last
/// read kept is dropped.
///
/// # Safety
/// `ranges` holds `2 * r` little-endian f64s.
#[no_mangle]
pub unsafe extern "C" fn pq_plan(ranges: *const u8, r: usize) -> f64 {
    let f = |b: &[u8]| f64::from_le_bytes(b.try_into().expect("8 bytes")) as u64;
    let plan: Vec<(u64, u64)> =
        if r == 0 { Vec::new() } else { std::slice::from_raw_parts(ranges, 16 * r).chunks(16).map(|p| (f(&p[..8]), f(&p[8..]))).collect() };
    with_state(|state| {
        state.stream = None;
        state.seconds_stream = None;
        state.plan = plan;
        Ok(0.0)
    })
}

/// The last read's directory: eleven u32s per column (see `pq_read`).
#[no_mangle]
pub extern "C" fn pq_directory() -> *const u32 {
    STATE.with(|s| s.borrow().as_ref().map_or(std::ptr::null(), |st| st.directory.as_ptr()))
}

/// The size of the allocation the budget refused, if one was (the module then stopped).
#[no_mangle]
pub extern "C" fn pq_refused() -> usize {
    REFUSED.swap(0, Relaxed)
}

/// The allowance a read went past, if one did (the module then stopped).
#[no_mangle]
pub extern "C" fn pq_overworked() -> f64 {
    OVERWORKED.swap(0, Relaxed) as f64
}

/// The last read's work, and what it was allowed (for tests).
#[no_mangle]
pub extern "C" fn pq_work(allowed: u32) -> f64 {
    (if allowed != 0 { &WORK_ALLOWED } else { &WORK_DONE }).load(Relaxed) as f64
}

/// Free the last read's buffers.
#[no_mangle]
pub extern "C" fn pq_read_end() {
    STATE.with(|s| {
        if let Some(st) = s.borrow_mut().as_mut() {
            st.outs = Vec::new();
            st.directory = Vec::new();
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::NullArray;

    // Offset indexes are read only when they span at most MAX_INDEX_SPAN
    // bytes: arrow-rs reads them in one piece, gaps included.
    #[test]
    fn offset_indexes_are_read_only_when_close_together() {
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(parse_message_type("message s { required int32 a; }").unwrap())));
        let meta = |at: &[(i64, i32)]| {
            let groups = at
                .iter()
                .map(|&(offset, length)| {
                    let c = ColumnChunkMetaData::builder(schema.column(0))
                        .set_offset_index_offset(Some(offset))
                        .set_offset_index_length(Some(length))
                        .build()
                        .unwrap();
                    RowGroupMetaData::builder(schema.clone()).set_num_rows(1).set_column_metadata(vec![c]).build().unwrap()
                })
                .collect();
            ParquetMetaData::new(FileMetaData::new(1, at.len() as i64, None, None, schema.clone(), None), groups)
        };
        assert!(!offset_indexes_fit(&ParquetMetaData::new(FileMetaData::new(1, 0, None, None, schema.clone(), None), vec![])));
        assert!(offset_indexes_fit(&meta(&[(1_000, 20), (1_020, 20)])));
        assert!(offset_indexes_fit(&meta(&[(4, 20), (MAX_INDEX_SPAN - 16, 20)])));
        assert!(!offset_indexes_fit(&meta(&[(4, 20), (MAX_INDEX_SPAN - 15, 20)])));
        assert!(!offset_indexes_fit(&meta(&[(4, 20), (i64::MAX - 5, 20)])));
    }

    // Row groups of 0 to i32::MAX rows, and column chunks that share no bytes.
    #[test]
    fn layouts_that_arrow_rs_would_misread_are_refused() {
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(parse_message_type("message s { required int32 a; }").unwrap())));
        // Row groups of `rows` rows, each one chunk of `size` bytes at `at`.
        let meta = |groups: &[(i64, i64, i64)]| {
            let groups = groups
                .iter()
                .map(|&(rows, at, size)| {
                    let c = ColumnChunkMetaData::builder(schema.column(0))
                        .set_data_page_offset(at)
                        .set_total_compressed_size(size)
                        .build()
                        .unwrap();
                    RowGroupMetaData::builder(schema.clone()).set_num_rows(rows).set_column_metadata(vec![c]).build().unwrap()
                })
                .collect();
            ParquetMetaData::new(FileMetaData::new(1, 0, None, None, schema.clone(), None), groups)
        };
        let code = |m: &ParquetMetaData| check_layout(m).err().map(|Fail(c, why)| (c, why));
        assert!(code(&meta(&[(10, 4, 100), (10, 104, 100)])).is_none());
        assert!(code(&meta(&[(i64::from(i32::MAX), 4, 100), (i64::from(i32::MAX), 104, 100), (0, 204, 0)])).is_none());
        let (c, why) = code(&meta(&[(10, 4, 100), (10, 103, 100)])).unwrap();
        assert!(c == -1.0 && why.contains("share bytes"), "{why}");
        assert!(code(&meta(&[(10, 4, 100), (10, 4, 100)])).is_some());
        assert_eq!(code(&meta(&[(-1, 4, 100)])).unwrap().0, -1.0);
        assert_eq!(code(&meta(&[(i64::from(i32::MAX) + 1, 4, 100)])).unwrap().0, -3.0);
        assert_eq!(code(&meta(&[(10, 4, -1)])).unwrap().0, -1.0);
        // At most `MAX_CHUNKS` column chunks: JavaScript holds objects for each.
        let many: Vec<_> = (0..=MAX_CHUNKS as i64).map(|k| (1, 4 + k, 1)).collect();
        let (c, why) = code(&meta(&many)).unwrap();
        assert!(c == -3.0 && why.contains("column chunks"), "{why}");
    }

    // Only a top-level, not repeated, BYTE_ARRAY DECIMAL loses its
    // annotation: arrow-rs is told to read only those as bytes, and refused
    // the whole schema when a nested or repeated one lost it too.
    #[test]
    fn only_top_level_byte_array_decimals_lose_their_annotation() {
        use parquet::basic::ConvertedType;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema = parse_message_type(
            "message s { required binary d (DECIMAL(5,1)); optional group l (LIST) { repeated group list { optional binary element (DECIMAL(5,1)); } } repeated binary r (DECIMAL(5,1)); required int32 x; }",
        )
        .unwrap();
        let mut file = Vec::new();
        SerializedFileWriter::new(&mut file, Arc::new(schema), Default::default()).unwrap().close().unwrap();
        let n = file.len();
        let length = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
        let footer = drop_text(&file[n - 8 - length..n - 8], false).unwrap();
        let meta = ParquetMetaDataReader::decode_metadata(&footer).unwrap();
        let descr = meta.file_metadata().schema_descr();
        let converted: Vec<_> = (0..descr.num_columns()).map(|l| descr.column(l).converted_type()).collect();
        assert_eq!(converted, [ConvertedType::NONE, ConvertedType::DECIMAL, ConvertedType::DECIMAL, ConvertedType::NONE]);
    }

    // A column of nulls only is `.` in every row, read as numbers or as
    // 64-bit integers (an INT64 column of logical type UNKNOWN reads as
    // the second; no writer at hand makes one, so the array is built here).
    #[test]
    fn null_columns_are_missing() {
        let a = NullArray::new(3);
        let col = Column { name: "x", ranges: &[(0, 3)], at: 0 };
        let (mut values, mut codes) = (vec![1.0], vec![0]);
        assert!(add_numbers(&a, &mut values, &mut codes, &col).is_ok());
        assert_eq!(codes, [0, 1, 1, 1]);
        assert!(values[1..].iter().all(|v| v.is_nan()));
        let (mut values, mut codes) = (vec![7i64], vec![0]);
        assert!(add_bigints(&a, &mut values, &mut codes, &col).is_ok());
        assert_eq!((values, codes), (vec![7, 0, 0, 0], vec![0, 1, 1, 1]));
    }
}
