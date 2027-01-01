// SPDX-License-Identifier: MIT
//! The C interface of src/lance/quixote_lance.h over Lance's own table crate. Its comments say what a caller can rely on.
//!
//! Quixote has threads of its own. So each reader drives a Tokio runtime on the thread that calls it, and nothing here
//! starts a pool for the process, except the one that Lance needs for large dictionaries.
use std::ffi::{CStr, CString, c_char, c_int};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Once};

use arrow::array::{Array, RecordBatch, StructArray};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, to_ffi};
use futures::StreamExt;
use futures::stream::BoxStream;
use lance_core::Error;
use lance_core::cache::{CacheBackend, LanceCache, MokaCacheBackend};
use lance_core::datatypes::Schema;
use lance_core::utils::tokio::{ComputeConfig, configure};
use lance_file::version::ConcreteFileVersion;
use lance_table_runtime::{FragReadConfig, FragmentReader, Table, TableBuilder, TableSession};
use tokio::runtime::{Builder, Runtime};

const ABI: u32 = 1;
const LANCE_VERSION: &CStr = c"16.0.0-rc.4";

/// Lance decompresses large dictionaries in a pool with a thread for almost every CPU. Eight were as fast as 32.
const DICTIONARY_THREADS: usize = 8;
/// The threads of one reader that wait for files.
const FILE_THREADS: usize = 4;

const OK: c_int = 0;
const IO: c_int = 1;
const NOT_FOUND: c_int = 2;
const UNSUPPORTED: c_int = 3;
const INTERNAL: c_int = 4;

struct Failure {
    code: c_int,
    text: String,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let code = match &error {
            Error::DatasetNotFound { .. } | Error::NotFound { .. } | Error::VersionNotFound { .. } => NOT_FOUND,
            Error::NotSupported { .. } => UNSUPPORTED,
            Error::Internal { .. } => INTERNAL,
            _ => IO,
        };
        Failure { code, text: without_locations(&error.to_string()) }
    }
}

/// Lance ends its messages with the place in its source, such as `, rust/lance-io/src/local.rs:120:9`. An error inside
/// another has one as well.
fn without_locations(text: &str) -> String {
    let is_location = |part: &&str| {
        let mut parts = part.rsplitn(3, ':');
        let mut number = || parts.next().is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        number() && number() && parts.next().is_some_and(|file| file.ends_with(".rs"))
    };
    text.split(", ").filter(|part| !is_location(part)).collect::<Vec<_>>().join(", ")
}

impl From<arrow::error::ArrowError> for Failure {
    fn from(error: arrow::error::ArrowError) -> Self {
        Failure { code: INTERNAL, text: error.to_string() }
    }
}

impl From<std::io::Error> for Failure {
    fn from(error: std::io::Error) -> Self {
        Failure { code: IO, text: error.to_string() }
    }
}

fn misuse(text: &str) -> Failure {
    Failure { code: INTERNAL, text: text.to_string() }
}

/// Runs the body of a C function. No panic can pass through C, so it becomes an error as well.
unsafe fn guard(error: *mut *mut c_char, body: impl FnOnce() -> Result<(), Failure>) -> c_int {
    unsafe { guard_with_note(error, "", body) }
}

/// The same with a note after the text of an error that a damaged file can cause.
unsafe fn guard_with_note(error: *mut *mut c_char, note: &str, body: impl FnOnce() -> Result<(), Failure>) -> c_int {
    let mut failure = match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(())) => return OK,
        Ok(Err(failure)) => failure,
        Err(panic) => {
            let text = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
                .unwrap_or_default();
            Failure { code: INTERNAL, text: format!("panic in Lance: {text}") }
        }
    };
    if failure.code == IO || failure.code == INTERNAL {
        failure.text += note;
    }
    if !error.is_null() {
        let text = CString::new(failure.text.replace('\0', " ")).unwrap_or_default();
        unsafe { *error = text.into_raw() };
    }
    failure.code
}

/// The latest or one earlier version of a table.
pub struct TableHandle {
    table: Arc<Table>,
    /// The first row of each fragment, and then the number of all rows. Deleted rows do not count.
    starts: Arc<[u64]>,
    cache: Arc<dyn CacheBackend>,
}

fn runtime() -> std::io::Result<Runtime> {
    Builder::new_current_thread().enable_all().max_blocking_threads(FILE_THREADS).thread_name("quixote-lance").build()
}

fn prepare_process() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // The caller gets the text of a panic, so it does not have to appear on stderr as well.
        std::panic::set_hook(Box::new(|_| {}));
        let cpus = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        // Fails if it is configured already. Only this function does that.
        let _ = configure(ComputeConfig {
            cpu_threads: Some(cpus.min(DICTIONARY_THREADS)),
            io_core_reservation: Some(0),
        });
    });
}

impl TableHandle {
    pub fn open(path: &str, version: u64, cache_bytes: usize) -> Result<Self, Error> {
        prepare_process();
        let cache: Arc<dyn CacheBackend> = Arc::new(MokaCacheBackend::with_capacity(cache_bytes));
        // The other cache is for indices, which nothing here reads.
        let session = TableSession::with_caches(
            LanceCache::with_capacity(0),
            LanceCache::with_backend(cache.clone()),
            Default::default(),
        );
        let mut builder = TableBuilder::from_uri(path).with_session(Arc::new(session));
        if version != 0 {
            builder = builder.with_version(version);
        }
        let (table, starts) = runtime()?.block_on(async {
            let table = builder.load().await?;
            let mut starts = vec![0u64];
            let mut end = 0;
            for fragment in table.get_fragments() {
                end += fragment.count_rows().await? as u64;
                starts.push(end);
            }
            Ok::<_, Error>((table, starts))
        })?;
        Ok(TableHandle { table: Arc::new(table), starts: starts.into(), cache })
    }
}

/// Lance 15 could write files that say 2.3 before that format was final. Nothing in them tells them apart, and reading
/// them fails here and there.
const PREVIEW_NOTE: &str = ". The table has file format 2.3. If a version of Lance before 16 wrote it, that was a \
    preview of the format, which cannot be read. Write the table again with Lance 16 then";

/// Reads one range or one list of rows after another.
pub struct ReaderHandle {
    note: &'static str,
    // Dropped in this order: the stream and the fragment before the runtime that they run on.
    batches: BoxStream<'static, Result<RecordBatch, Error>>,
    fragment: Option<(usize, FragmentReader)>,
    schema: Schema,
    types: Vec<arrow::datatypes::DataType>,
    starts: Arc<[u64]>,
    table: Arc<Table>,
    runtime: Runtime,
}

impl ReaderHandle {
    fn open(table: &TableHandle, columns: &[u32]) -> Result<Self, Failure> {
        let all = table.table.schema();
        let fields = columns
            .iter()
            .map(|&column| all.fields.get(column as usize).cloned().ok_or_else(|| misuse("no such column")))
            .collect::<Result<Vec<_>, _>>()?;
        if fields.is_empty() {
            return Err(misuse("a reader needs a column"));
        }
        let schema = Schema { fields, metadata: Default::default() };
        let types = arrow::datatypes::Schema::from(&schema).fields.iter().map(|field| field.data_type().clone()).collect();
        let preview = table.table.manifest().data_storage_format.version == ConcreteFileVersion::V2_3;
        Ok(ReaderHandle {
            note: if preview { PREVIEW_NOTE } else { "" },
            batches: futures::stream::empty().boxed(),
            fragment: None,
            schema,
            types,
            starts: table.starts.clone(),
            table: table.table.clone(),
            runtime: runtime()?,
        })
    }

    fn range(&mut self, begin: u64, end: u64, batch_rows: u32) -> Result<(), Failure> {
        self.batches = futures::stream::empty().boxed();
        // The last fragment that starts at or before the row. Those before it can be empty.
        let index = self.starts.partition_point(|&start| start <= begin).wrapping_sub(1);
        if begin >= end || index + 1 >= self.starts.len() || end > self.starts[index + 1] || batch_rows == 0 {
            return Err(misuse("a range has to be a part of one fragment"));
        }
        if self.fragment.as_ref().is_none_or(|(open, _)| *open != index) {
            self.fragment = None;
            let fragment = self.table.get_fragments().into_iter().nth(index).ok_or_else(|| misuse("no such fragment"))?;
            let reader = self.runtime.block_on(fragment.open(&self.schema, FragReadConfig::default()))?;
            self.fragment = Some((index, reader));
        }
        let Some((_, reader)) = &self.fragment else { return Err(misuse("no open fragment")) };
        let start = self.starts[index];
        // Counts rows as this interface does: without the deleted ones.
        let stream = self
            .runtime
            .block_on(reader.read_range((begin - start) as u32..(end - start) as u32, batch_rows))?;
        // One batch after the other. More at a time would only hold more memory, as they all decode on this thread.
        self.batches = stream.then(|batch| batch).boxed();
        Ok(())
    }

    fn rows(&mut self, rows: &[u64]) -> Result<(), Failure> {
        self.batches = futures::stream::empty().boxed();
        let last = *self.starts.last().unwrap_or(&0);
        if !rows.is_sorted_by(|a, b| a < b) || rows.last().is_none_or(|&row| row >= last) {
            return Err(misuse("rows have to increase and to be in the table"));
        }
        let batch = self.runtime.block_on(self.table.take(rows, &self.schema))?;
        if batch.num_rows() != rows.len() {
            return Err(misuse("Lance returned another number of rows than it was asked for"));
        }
        self.batches = futures::stream::iter([Ok(batch)]).boxed();
        Ok(())
    }

    fn next(&mut self) -> Result<Option<RecordBatch>, Failure> {
        let Some(batch) = self.runtime.block_on(self.batches.next()).transpose()? else { return Ok(None) };
        // The caller reads the buffers as the schema of the table says.
        if !batch.columns().iter().map(|column| column.data_type()).eq(self.types.iter()) {
            return Err(misuse("Lance returned another type than the schema has"));
        }
        Ok(Some(batch))
    }
}

/// See the header for the rules that callers of these functions follow.
#[unsafe(no_mangle)]
pub extern "C" fn qxl_abi() -> u32 {
    ABI
}

#[unsafe(no_mangle)]
pub extern "C" fn qxl_lance_version() -> *const c_char {
    LANCE_VERSION.as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_free_text(text: *mut c_char) {
    if !text.is_null() {
        drop(unsafe { CString::from_raw(text) });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_open(
    path: *const c_char,
    version: u64,
    cache_bytes: u64,
    out: *mut *mut TableHandle,
    error: *mut *mut c_char,
) -> c_int {
    unsafe {
        guard(error, || {
            let path = CStr::from_ptr(path).to_str().map_err(|_| misuse("the path is not UTF-8"))?;
            *out = Box::into_raw(Box::new(TableHandle::open(path, version, cache_bytes as usize)?));
            Ok(())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_close(table: *mut TableHandle) {
    if !table.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(table) })));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_version(table: *const TableHandle) -> u64 {
    unsafe { (*table).table.version_id() }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_schema(
    table: *const TableHandle,
    out: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> c_int {
    unsafe {
        guard(error, || {
            let schema = arrow::datatypes::Schema::from((*table).table.schema());
            std::ptr::write(out, FFI_ArrowSchema::try_from(&schema)?);
            Ok(())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_starts(table: *const TableHandle, fragments: *mut usize) -> *const u64 {
    unsafe {
        let starts = &(*table).starts;
        *fragments = starts.len() - 1;
        starts.as_ptr()
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_table_cached_bytes(table: *const TableHandle) -> u64 {
    unsafe { (*table).cache.approx_size_bytes() as u64 }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_reader_open(
    table: *const TableHandle,
    columns: *const u32,
    count: usize,
    out: *mut *mut ReaderHandle,
    error: *mut *mut c_char,
) -> c_int {
    unsafe {
        guard(error, || {
            let columns = if count == 0 { &[] } else { std::slice::from_raw_parts(columns, count) };
            *out = Box::into_raw(Box::new(ReaderHandle::open(&*table, columns)?));
            Ok(())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_reader_close(reader: *mut ReaderHandle) {
    if !reader.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(reader) })));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_reader_range(
    reader: *mut ReaderHandle,
    begin: u64,
    end: u64,
    batch_rows: u32,
    error: *mut *mut c_char,
) -> c_int {
    unsafe { guard_with_note(error, (*reader).note, || (*reader).range(begin, end, batch_rows)) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_reader_rows(
    reader: *mut ReaderHandle,
    rows: *const u64,
    count: usize,
    error: *mut *mut c_char,
) -> c_int {
    unsafe {
        guard_with_note(error, (*reader).note, || {
            let rows = if count == 0 { &[] } else { std::slice::from_raw_parts(rows, count) };
            (*reader).rows(rows)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn qxl_reader_next(
    reader: *mut ReaderHandle,
    out: *mut FFI_ArrowArray,
    error: *mut *mut c_char,
) -> c_int {
    unsafe {
        guard_with_note(error, (*reader).note, || {
            let array = match (*reader).next()? {
                Some(batch) => to_ffi(&StructArray::from(batch).to_data())?.0,
                None => FFI_ArrowArray::empty(),
            };
            std::ptr::write(out, array);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::without_locations;

    #[test]
    fn messages_lose_only_the_places_in_the_source() {
        let text = "not found: a, b.rs, of x, /x/rust/lance-io/src/local.rs:120:9, src/read.rs:7:1";
        assert_eq!(without_locations(text), "not found: a, b.rs, of x");
        assert_eq!(without_locations("rows 1:2, 3:4"), "rows 1:2, 3:4");
    }
}
