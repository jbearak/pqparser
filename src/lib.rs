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
use std::io::{BufReader, Read};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrowPrimitiveType};
use arrow_schema::{DataType, TimeUnit as ArrowUnit};
use base64::Engine as _;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy, RowSelector,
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
    fn fits(more: usize) -> bool {
        let fits = LIVE.load(Relaxed).saturating_add(more) <= LIMIT.load(Relaxed);
        if !fits {
            REFUSED.store(more.max(1), Relaxed);
        }
        fits
    }
}

unsafe impl GlobalAlloc for Budget {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !Budget::fits(layout.size()) {
            return std::ptr::null_mut();
        }
        let p = System.alloc(layout);
        if !p.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !Budget::fits(layout.size()) {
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

    // `realloc` is GlobalAlloc's: a new block, the old copied and freed, so
    // both count while both are held.
}

#[global_allocator]
static ALLOCATOR: Budget = Budget;

#[link(wasm_import_module = "env")]
extern "C" {
    /// Copy `len` bytes of the file from `offset` to `ptr`; 0 on success.
    fn host_read(ptr: *mut u8, len: usize, offset: f64) -> i32;
}

/// The file, read through JavaScript.
#[derive(Clone, Copy)]
struct Host {
    len: u64,
}

struct HostRead {
    at: u64,
    end: u64,
}

impl Read for HostRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // In u64: a file can be larger than wasm32's usize holds.
        let n = (buf.len() as u64).min(self.end - self.at) as usize;
        if n > 0 {
            if unsafe { host_read(buf.as_mut_ptr(), n, self.at as f64) } != 0 {
                return Err(std::io::Error::other("reading the file failed"));
            }
            self.at += n as u64;
        }
        Ok(n)
    }
}

/// The file from `start`, read through `inner`. arrow-rs reads only page
/// headers so (the footer is read whole, by `load`); it also asks for one
/// at a page it has read the header of, and then does not read. Before the
/// first read, the bytes at `start` are checked to be a Thrift struct, as
/// `thrift_struct` says.
struct Checked {
    inner: BufReader<HostRead>,
    file: Host,
    start: u64,
    checked: bool,
}

impl Read for Checked {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.checked {
            let left = self.file.len.saturating_sub(self.start);
            let mut n = 4096;
            loop {
                let b = self.file.get_bytes(self.start, n.min(left) as usize).map_err(std::io::Error::other)?;
                match thrift_struct(&b) {
                    Ok(()) => break,
                    // Cut short: read more, up to `MAX_HEADER` bytes.
                    Err(true) if n < left && n < MAX_HEADER => n = n.saturating_mul(4),
                    Err(_) => return Err(std::io::Error::other(format!("the page header at byte {} is damaged", self.start))),
                }
            }
            self.checked = true;
        }
        self.inner.read(buf)
    }
}

impl Length for Host {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Host {
    type T = Checked;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let inner = BufReader::with_capacity(64 << 10, HostRead { at: start.min(self.len), end: self.len });
        Ok(Checked { inner, file: *self, start, checked: false })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if start.checked_add(length as u64).is_none_or(|e| e > self.len) {
            return Err(parquet::errors::ParquetError::EOF(format!(
                "bytes {start} to {} are past the end of the file",
                start + length as u64
            )));
        }
        let mut v = vec![0u8; length];
        if length > 0 && unsafe { host_read(v.as_mut_ptr(), length, start as f64) } != 0 {
            return Err(parquet::errors::ParquetError::General("reading the file failed".into()));
        }
        // With offset indexes, arrow-rs reads a page with its header so. (A
        // header cut short is arrow-rs's to refuse: it reads no further.)
        if PAGES.with(|p| p.borrow().contains(&start)) && thrift_struct(&v) == Err(false) {
            return Err(parquet::errors::ParquetError::General(format!("the page header at byte {start} is damaged")));
        }
        Ok(v.into())
    }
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
}

thread_local! {
    static STATE: RefCell<Option<State>> = const { RefCell::new(None) };
    static RESULT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// Where the pages of chunks with offset indexes start (each chunk's first page too).
    static PAGES: RefCell<std::collections::HashSet<u64>> = RefCell::new(std::collections::HashSet::new());
}

/// Hand `bytes` to JavaScript (`pq_result` and `pq_result_len`).
fn result(bytes: Vec<u8>) {
    RESULT.with(|r| *r.borrow_mut() = bytes);
}

/// An error: its message, and -1 (the file is damaged) or -2 (the column cannot be read so).
struct Fail(f64, String);

impl From<String> for Fail {
    fn from(message: String) -> Self {
        Fail(-1.0, message)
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
            let mut pages = std::collections::HashSet::new();
            for (g, group) in meta.row_groups().iter().enumerate() {
                let index = meta.page_index_for_row_group(g);
                for (c, chunk) in group.columns().iter().enumerate() {
                    if let Some(i) = index.offset_index(c) {
                        pages.insert(chunk.byte_range().0);
                        pages.extend(i.page_locations().iter().map(|p| p.offset as u64));
                    }
                }
            }
            PAGES.with(|p| *p.borrow_mut() = pages);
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
                })
            });
            0.0
        }
        Err(e) => {
            result(e.into_bytes());
            -1.0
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

/// Whether each offset index is a Thrift struct (see `thrift_struct`).
fn offset_indexes_parse(file: &Host, meta: &ParquetMetaData) -> bool {
    meta.row_groups().iter().flat_map(|g| g.columns()).all(|c| match (c.offset_index_offset(), c.offset_index_length()) {
        (Some(at), Some(n)) => match (u64::try_from(at), usize::try_from(n)) {
            (Ok(at), Ok(n)) => file.get_bytes(at, n).is_ok_and(|b| thrift_struct(&b).is_ok()),
            _ => false,
        },
        _ => true,
    })
}

/// The metadata with the offset indexes, when the file has them, they span
/// at most `MAX_INDEX_SPAN` bytes, and they read. They only spare a read
/// some pages, so without them a file reads the same.
fn with_offset_indexes(file: &Host, meta: ParquetMetaData) -> ParquetMetaData {
    if !offset_indexes_fit(&meta) || !offset_indexes_parse(file, &meta) {
        return meta;
    }
    let mut r = ParquetMetaDataReader::new_with_metadata(meta.clone())
        .with_column_index_policy(PageIndexPolicy::Skip)
        .with_offset_index_policy(PageIndexPolicy::Optional);
    match r.read_page_indexes(file).and_then(|_| r.finish()) {
        Ok(m) => m,
        Err(_) => meta,
    }
}

/// The file's footer as bytes.
fn footer_bytes(file: &Host) -> Result<Vec<u8>, String> {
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
    Ok(file.get_bytes(file.len - 8 - n, n as usize).map_err(|e| e.to_string())?.to_vec())
}

/// The footer, and the offset indexes when there are any and they read.
fn load(file: &Host) -> Result<Loaded, String> {
    let mut footer = footer_bytes(file)?;
    if thrift_struct(&footer).is_err() {
        return Err("the footer is damaged".into());
    }
    match ParquetMetaDataReader::decode_metadata(&footer) {
        Ok(meta) if !zero_dictionary_offset(&meta) && !unknown_logical(&meta) => {
            return Ok(Loaded { meta: true_rows(with_offset_indexes(file, meta)), footer: None, ignored: Vec::new() })
        }
        _ => {}
    }
    // arrow-rs refuses some footers other readers take; each is mended and
    // the footer read again.
    let mut ignored = Vec::new();
    let mut tries = 0;
    let mut meta = loop {
        let e = match ParquetMetaDataReader::decode_metadata(&footer) {
            Ok(meta) => break meta,
            Err(e) => e.to_string(),
        };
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
            let mended = drop_misfits(&footer, name, &e);
            if mended.is_some() {
                ignored.push((name.to_string(), e.trim_start_matches("Parquet error: ").to_string()));
            }
            mended
        } else {
            // A column chunk's field of the wrong type (Dremio writes a list
            // where Parquet has bloom_filter_length): it is left out.
            drop_misfit_fields(&footer)
        };
        footer = mended.ok_or(e)?;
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
/// reads no more rows than the footer's count.
fn true_rows(meta: ParquetMetaData) -> ParquetMetaData {
    let rows: i64 = meta.row_groups().iter().map(|g| g.num_rows()).sum();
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

/// Thrift's compact protocol, as far as the footer's mending needs it.
struct Thrift<'a> {
    b: &'a [u8],
    at: usize,
}

impl Thrift<'_> {
    fn byte(&mut self) -> Option<u8> {
        let x = *self.b.get(self.at)?;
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

    fn i32(&mut self) -> Option<i32> {
        let v = self.varint()? as u32;
        Some((v >> 1) as i32 ^ -((v & 1) as i32))
    }

    /// The next field's id and type, or `None` at the struct's end.
    fn field(&mut self, last: &mut i16) -> Option<Option<(i16, u8)>> {
        let x = self.byte()?;
        if x == 0 {
            return Some(None);
        }
        *last = match x >> 4 {
            0 => self.i32()? as i16,
            delta => *last + delta as i16,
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
            // A boolean in a list or map: arrow-rs reads none of its bytes, and
            // Parquet's metadata has none, so it is refused.
            1 | 2 => return None,
            3 => self.at = self.at.checked_add(1)?,
            4..=6 => drop(self.varint()?),
            7 => self.at = self.at.checked_add(8)?,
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
        (self.at <= self.b.len()).then_some(())
    }
}

/// Whether `b` starts with a whole Thrift struct (compact protocol). Footers,
/// page headers and offset indexes are checked so before arrow-rs reads
/// them: arrow-rs skips a list of booleans without reading it, so a list
/// header of six bytes, claiming two billion of them, keeps it busy for
/// seconds, and a few hundred such headers for hours.
/// Err(true): `b` ends before the struct does.
fn thrift_struct(b: &[u8]) -> Result<(), bool> {
    let mut t = Thrift { b, at: 0 };
    t.skip(12, false, 0).ok_or(t.at >= b.len())
}

/// The most bytes a page header may take.
const MAX_HEADER: u64 = 64 << 20;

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
fn copy_struct(t: &mut Thrift, out: &mut Vec<u8>, path: &mut Vec<i16>, dropped: &mut usize) -> Option<()> {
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
    let mut t = Thrift { b: v, at: 0 };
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
fn drop_misfits(footer: &[u8], name: &str, e: &str) -> Option<Vec<u8>> {
    let fixed = |which: &[usize]| {
        let (f, _) = drop_annotation(footer, name, which)?;
        match ParquetMetaDataReader::decode_metadata(&f) {
            Ok(_) => Some(f),
            Err(again) => (again.to_string() != e).then_some(f),
        }
    };
    let first = |k: usize| (0..k).collect::<Vec<usize>>();
    let (_, n) = drop_annotation(footer, name, &[])?;
    fixed(&first(n))?;
    // Dropping the first `lo` leaves the error; dropping the first `hi` changes it.
    let (mut lo, mut hi) = (0, n);
    while hi - lo > 1 {
        let mid = (lo + hi) / 2;
        if fixed(&first(mid)).is_some() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    if let Some(f) = fixed(&[hi - 1]) {
        return Some(f);
    }
    let mut which = first(hi);
    // Each put back reads the footer again: past a few dozen, all stay dropped.
    if hi > 64 {
        return fixed(&which);
    }
    for j in (0..hi - 1).rev() {
        let fewer: Vec<usize> = which.iter().copied().filter(|&x| x != j).collect();
        if fixed(&fewer).is_some() {
            which = fewer;
        }
    }
    fixed(&which)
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
/// With `all` false, only JSON's.
fn drop_text(footer: &[u8], all: bool) -> Option<Vec<u8>> {
    rewrite_schema(footer, |fields| {
        let text = fields.iter().any(|(id, ty, v)| match (id, ty) {
            (10, 12) => logical_of(v).is_some_and(|(k, _)| k == 12 || (all && matches!(k, 1 | 4))),
            (6, 5) => Thrift { b: v, at: 0 }.i32().is_some_and(|c| c == 19 || (all && matches!(c, 0 | 4))),
            _ => false,
        });
        if text {
            fields.retain(|f| f.0 != 6 && f.0 != 10);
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
    o.push('"');
    for b in bytes {
        let _ = write!(o, "{b:02x}");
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
        let slice = if bytes.len() > 8 && bytes[..4] == [255; 4] { &bytes[8..] } else { &bytes[..] };
        let message = arrow_ipc::root_as_message(slice).map_err(|e| e.to_string())?;
        let schema = message.header_as_schema().ok_or("the message is not a schema")?;
        arrow_ipc::convert::try_fb_to_schema(schema).map_err(|e| e.to_string())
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
        DataType::Decimal32(_, s) => numbers::<Decimal32Type>(a, values, codes, |v| v as f64 / pow10(*s)),
        DataType::Decimal64(_, s) => numbers::<Decimal64Type>(a, values, codes, |v| v as f64 / pow10(*s)),
        DataType::Decimal128(_, s) => numbers::<Decimal128Type>(a, values, codes, |v| v as f64 / pow10(*s)),
        // Up to 15 digits in more than 16 bytes, which arrow-rs reads as 256 bits.
        DataType::Decimal256(_, s) => numbers::<Decimal256Type>(a, values, codes, |v| v.as_i128() as f64 / pow10(*s)),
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
        let mut remap = vec![u32::MAX; values.len()];
        let codes = codes.get_or_insert_with(Vec::new);
        for k in d.keys().iter() {
            codes.push(match k {
                None => u32::MAX,
                Some(k) => {
                    let k = k as usize;
                    if remap[k] == u32::MAX {
                        remap[k] = ends.len() as u32;
                        put(bytes, value(k)?);
                        ends.push(bytes.len() as u32);
                    }
                    remap[k]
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
    let any_json = (0..roots.len()).any(json);
    let meta = if state.lossy || any_json {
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
            _ => f.clone(),
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    ArrowReaderMetadata::try_new(meta, options.with_schema(schema)).map_err(|e| e.to_string())
}

/// Read the rows of `ranges` ([start, count], ascending and apart) of the
/// top-level `fields`, each as `modes` says, in one pass, so that a page is
/// decompressed once however many of its rows are asked for.
fn read(state: &mut State, fields: &[usize], modes: &[u8], ranges: &[(u64, u64)]) -> Result<Vec<Out>, Fail> {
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
    let (groups, select) = selection(&meta, ranges);
    if !groups.is_empty() && count > 0 {
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(state.file, arrow)
            .with_projection(ProjectionMask::roots(schema, fields.iter().copied()))
            .with_row_groups(groups)
            .with_row_selection(RowSelection::from(select))
            .with_batch_size(count.clamp(1, 1 << 16) as usize)
            // Skip the rows between those asked for: a mask would decode them.
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .build()
            .map_err(|e| e.to_string())?;
        let mut at = 0;
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            for (k, out) in outs.iter_mut().enumerate() {
                let a = batch.column(k).as_ref();
                let col = Column { name: names[k], ranges, at };
                match out {
                    Out::Number { values, codes } => add_numbers(a, values, codes, &col)?,
                    Out::BigInt { values, codes } => add_bigints(a, values, codes, &col)?,
                    Out::Text { bytes, ends, missing, codes, .. } => add_bytes(a, bytes, ends, missing, codes, modes[k] == TEXT, &col)?,
                }
            }
            at += batch.num_rows();
        }
        if at as u64 != count {
            return Err(Fail(
                -1.0,
                format!("the file holds {at} of the {count} rows asked for: its pages hold fewer values than its footer says"),
            ));
        }
        check_int96(state, fields, &names, &outs, ranges, count)?;
    }
    Ok(outs)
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
fn check_int96(state: &mut State, fields: &[usize], names: &[&str], outs: &[Out], ranges: &[(u64, u64)], count: u64) -> Result<(), Fail> {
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
                Some(parquet::basic::Type::INT96) => {
                    Arc::new(f.as_ref().clone().with_data_type(DataType::Timestamp(ArrowUnit::Second, None)))
                }
                _ => f.clone(),
            })
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(schema));
        state.seconds = Some(ArrowReaderMetadata::try_new(state.meta.clone(), options.with_schema(schema)).map_err(|e| e.to_string())?);
    }
    let seconds = state.seconds.clone().expect("set above");
    let descr = state.meta.file_metadata().schema_descr();
    let (groups, select) = selection(&state.meta, ranges);
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(state.file, seconds)
        .with_projection(ProjectionMask::roots(descr, int96.iter().map(|&k| fields[k])))
        .with_row_groups(groups)
        .with_row_selection(RowSelection::from(select))
        .with_batch_size(count.clamp(1, 1 << 16) as usize)
        // Skip the rows between those asked for: a mask would decode them.
        .with_row_selection_policy(RowSelectionPolicy::Selectors)
        .build()
        .map_err(|e| e.to_string())?;
    let mut at = 0usize;
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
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
        at += batch.num_rows();
    }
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
pub unsafe extern "C" fn pq_read(fields: *const u32, modes: *const u8, n: usize, ranges: *const u8, r: usize) -> f64 {
    let fields: Vec<usize> = std::slice::from_raw_parts(fields, n).iter().map(|&f| f as usize).collect();
    let modes = std::slice::from_raw_parts(modes, n).to_vec();
    // Little-endian f64s, read bytewise: the buffer need not be aligned.
    let f = |b: &[u8]| f64::from_le_bytes(b.try_into().expect("8 bytes")) as u64;
    let ranges: Vec<(u64, u64)> = std::slice::from_raw_parts(ranges, 16 * r).chunks(16).map(|p| (f(&p[..8]), f(&p[8..]))).collect();
    with_state(|state| {
        state.outs.clear();
        state.directory.clear();
        let mut outs = match read(state, &fields, &modes, &ranges) {
            // Text that is not UTF-8: from now on, text is read as bytes and
            // each value that is not UTF-8 mended.
            Err(Fail(_, e)) if !state.lossy && e.contains("non UTF-8") => {
                state.lossy = true;
                state.arrow = None;
                read(state, &fields, &modes, &ranges)?
            }
            r => r?,
        };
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
