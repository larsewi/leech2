//! Safe-Rust adapter for the FFI callback bundle that drives the
//! callback-based path of `lch_block_create`. [`Callbacks`] is the repr-C
//! mirror of `lch_callbacks_t` from `leech2.h`; it is bound to one table at
//! a time via [`Callbacks::for_table`].
//!
//! Not `Send`/`Sync`: callbacks are invoked exclusively on the thread that
//! called `lch_block_create`, and the raw `usr_data` pointer is the C
//! caller's responsibility.

use std::ffi::{CString, c_char, c_void};

use anyhow::{Context, Result, bail};

use crate::cell::Cell;
use crate::config::FieldConfig;
use crate::ffi::{
    END_OF_TABLE, FfiCell, FfiCellPayload, SKIP_RECORD, SUCCESS, VALUE_NULL, cell_from_ffi,
};

type TableBeginFn = unsafe extern "C" fn(*const c_char, *mut c_void) -> i32;
type TableEndFn = unsafe extern "C" fn(*const c_char, *mut c_void) -> i32;
type ReadCellFn = unsafe extern "C" fn(
    *const c_char,
    usize,
    usize,
    *const c_char,
    *mut FfiCell,
    *mut c_void,
) -> i32;
type DestroyCellFn = unsafe extern "C" fn(*mut FfiCell, *mut c_void);

/// ABI-compatible mirror of `lch_callbacks_t` from `leech2.h`. Function fields
/// use `Option<unsafe extern "C" fn ...>` so a NULL function pointer on the C
/// side deserializes to `None`.
#[repr(C)]
pub struct Callbacks {
    pub table_begin: Option<TableBeginFn>,
    pub read_cell: Option<ReadCellFn>,
    pub destroy_cell: Option<DestroyCellFn>,
    pub table_end: Option<TableEndFn>,
    pub usr_data: *mut c_void,
}

/// Outcome of a `lch_table_begin_cb_t` invocation.
#[derive(Debug, PartialEq)]
pub enum BeginResult {
    /// Read the table's rows. `table_begin` returned `LCH_SUCCESS`, or no
    /// `table_begin` hook was provided.
    Proceed,
    /// The table is empty, so no rows are read. `table_begin` returned
    /// `LCH_END_OF_TABLE`.
    EndOfTable,
}

/// Outcome of a single `lch_read_cell_cb_t` invocation, after translating
/// the C-side return code into a Rust enum.
pub enum CellResult {
    /// `LCH_SUCCESS`: `out_cell` was populated; this is the decoded value.
    Cell(Cell),
    /// `LCH_END_OF_TABLE`: no row exists at this index; iteration stops.
    EndOfTable,
    /// `LCH_SKIP_RECORD`: drop the current row.
    SkipRecord,
}

/// Outcome of reading every requested cell of one row.
pub enum RowResult {
    /// The row's cells, in the order the columns were requested.
    Row(Vec<Cell>),
    /// The callback skipped the row.
    SkipRecord,
    /// No row exists at this index; iteration stops.
    EndOfTable,
}

impl Callbacks {
    /// Bind this callback bundle to one table. The returned handle owns the
    /// pre-encoded C strings for the table name and every field, so the inner
    /// row/cell loop never has to touch a `CString` itself.
    pub fn for_table(&self, name: &str, field_names: &[&str]) -> Result<TableCallbacks<'_>> {
        let table_c = CString::new(name)
            .with_context(|| format!("table name '{}' contains a NUL byte", name))?;
        let mut field_cstrings = Vec::with_capacity(field_names.len());
        for field in field_names {
            field_cstrings.push(CString::new(*field).with_context(|| {
                format!(
                    "field name '{}' in table '{}' contains a NUL byte",
                    field, name
                )
            })?);
        }
        Ok(TableCallbacks {
            inner: self,
            table_c,
            field_cstrings,
        })
    }

    /// Bind this bundle to one table, call `table_begin`, run `load`, then
    /// call `table_end`. `table_end` always fires when `table_begin`
    /// succeeded, including when `load` fails, so the caller's per-table
    /// resources (a DB cursor, a buffer) can always be released.
    ///
    /// Returns `None` when `table_begin` reports that the table is empty
    /// (`LCH_END_OF_TABLE`). Then neither `load` nor `table_end` runs.
    pub fn with_table<T>(
        &self,
        name: &str,
        field_names: &[&str],
        load: impl FnOnce(&TableCallbacks<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let bound = self.for_table(name, field_names)?;
        if bound.table_begin()? == BeginResult::EndOfTable {
            log::debug!("Table '{}' reported empty by table_begin", name);
            return Ok(None);
        }

        let load_result = load(&bound);
        let end_result = bound.table_end();

        if load_result.is_err()
            && let Err(end_err) = &end_result
        {
            log::warn!(
                "table_end for '{}' also failed after load error: {:#}",
                name,
                end_err
            );
        }
        let value = load_result?;
        end_result?;
        Ok(Some(value))
    }
}

/// A [`Callbacks`] bundle bound to one specific table. Holds the table name
/// and every field name pre-encoded as `CString` so the inner cell loop reuses
/// the same pointers across every callback invocation.
pub struct TableCallbacks<'a> {
    inner: &'a Callbacks,
    table_c: CString,
    field_cstrings: Vec<CString>,
}

impl TableCallbacks<'_> {
    /// Invoke the optional `table_begin` hook. A `None` hook is a successful
    /// no-op.
    pub fn table_begin(&self) -> Result<BeginResult> {
        let Some(callback) = self.inner.table_begin else {
            return Ok(BeginResult::Proceed);
        };
        let rc = unsafe { callback(self.table_c.as_ptr(), self.inner.usr_data) };
        match rc {
            SUCCESS => Ok(BeginResult::Proceed),
            END_OF_TABLE => Ok(BeginResult::EndOfTable),
            _ => bail!(
                "table_begin callback returned failure for table '{}'",
                self.table_c.to_string_lossy()
            ),
        }
    }

    /// Invoke the optional `table_end` hook. Fires for every table whose
    /// `table_begin` returned successfully, including on the error path.
    pub fn table_end(&self) -> Result<()> {
        let Some(cb) = self.inner.table_end else {
            return Ok(());
        };
        let rc = unsafe { cb(self.table_c.as_ptr(), self.inner.usr_data) };
        if rc == SUCCESS {
            Ok(())
        } else {
            bail!(
                "table_end callback returned failure for table '{}'",
                self.table_c.to_string_lossy()
            );
        }
    }

    /// Invoke the required `read_cell` hook for one (row, column) pair. `col`
    /// indexes the field-name list this handle was bound with.
    pub fn read_cell(&self, row: usize, col: usize) -> Result<CellResult> {
        let Some(cb) = self.inner.read_cell else {
            bail!(
                "table '{}' is callback-backed but no read_cell callback was provided",
                self.table_c.to_string_lossy()
            );
        };
        let field = &self.field_cstrings[col];
        let mut out = FfiCell {
            kind: VALUE_NULL,
            payload: FfiCellPayload { number: 0.0 },
        };
        let rc = unsafe {
            cb(
                self.table_c.as_ptr(),
                row,
                col,
                field.as_ptr(),
                &mut out,
                self.inner.usr_data,
            )
        };
        match rc {
            SUCCESS => {
                let cell = unsafe { cell_from_ffi("lch_block_create", &out) };
                // Hand the populated cell back for cleanup before acting on the
                // decode result, so a dynamically allocated text pointer is
                // released even when decoding fails. Fires for every kind; the
                // read_cell implementation decides what, if anything, to free.
                self.destroy_cell(&mut out);
                let Some(cell) = cell else {
                    bail!(
                        "invalid cell from callback for table '{}' row {} field '{}'",
                        self.table_c.to_string_lossy(),
                        row,
                        field.to_string_lossy(),
                    );
                };
                Ok(CellResult::Cell(cell))
            }
            END_OF_TABLE => Ok(CellResult::EndOfTable),
            SKIP_RECORD => Ok(CellResult::SkipRecord),
            _ => bail!(
                "read_cell callback returned failure for table '{}' row {} field '{}'",
                self.table_c.to_string_lossy(),
                row,
                field.to_string_lossy(),
            ),
        }
    }

    /// Read the cells of one row, in the order of `columns`. Each entry pairs
    /// a field's position in the bound field-name list with the config used
    /// to validate its cell. Stops early when the callback skips the row or
    /// reports the end of the table.
    pub fn read_row(&self, row: usize, columns: &[(usize, &FieldConfig)]) -> Result<RowResult> {
        let mut cells = Vec::with_capacity(columns.len());
        for &(col, field) in columns {
            match self.read_cell(row, col)? {
                CellResult::Cell(cell) => {
                    field
                        .check_cell(&cell)
                        .with_context(|| format!("row {}", row))?;
                    cells.push(cell);
                }
                CellResult::EndOfTable => return Ok(RowResult::EndOfTable),
                CellResult::SkipRecord => {
                    log::trace!(
                        "Callback skipped row {} of table '{}' at field '{}'",
                        row,
                        self.table_c.to_string_lossy(),
                        field.name,
                    );
                    return Ok(RowResult::SkipRecord);
                }
            }
        }
        Ok(RowResult::Row(cells))
    }

    /// Invoke the optional `destroy_cell` hook for a successfully read cell,
    /// regardless of kind. A `None` hook is a no-op.
    fn destroy_cell(&self, cell: &mut FfiCell) {
        if let Some(cb) = self.inner.destroy_cell {
            unsafe { cb(cell, self.inner.usr_data) };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::ffi::{FAILURE, SUCCESS, VALUE_TEXT};

    unsafe extern "C" fn fail_table_begin(_table: *const c_char, _usr_data: *mut c_void) -> i32 {
        FAILURE
    }

    unsafe extern "C" fn fail_table_end(_table: *const c_char, _usr_data: *mut c_void) -> i32 {
        FAILURE
    }

    fn callbacks_with_failing_begin() -> Callbacks {
        Callbacks {
            table_begin: Some(fail_table_begin),
            read_cell: None,
            destroy_cell: None,
            table_end: None,
            usr_data: std::ptr::null_mut(),
        }
    }

    fn callbacks_with_failing_end() -> Callbacks {
        Callbacks {
            table_begin: None,
            read_cell: None,
            destroy_cell: None,
            table_end: Some(fail_table_end),
            usr_data: std::ptr::null_mut(),
        }
    }

    #[test]
    fn test_table_begin_failure_propagates() {
        let callbacks = callbacks_with_failing_begin();
        let bound = callbacks.for_table("t", &["id"]).unwrap();
        let err = bound.table_begin().unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("table_begin callback returned failure"),
            "got: {msg}"
        );
        assert!(msg.contains("table 't'"), "got: {msg}");
    }

    #[test]
    fn test_table_end_failure_propagates() {
        let callbacks = callbacks_with_failing_end();
        let bound = callbacks.for_table("t", &["id"]).unwrap();
        let err = bound.table_end().unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("table_end callback returned failure"),
            "got: {msg}"
        );
        assert!(msg.contains("table 't'"), "got: {msg}");
    }

    fn empty_callbacks() -> Callbacks {
        Callbacks {
            table_begin: None,
            read_cell: None,
            destroy_cell: None,
            table_end: None,
            usr_data: std::ptr::null_mut(),
        }
    }

    fn expect_for_table_err(callbacks: &Callbacks, name: &str, fields: &[&str]) -> anyhow::Error {
        match callbacks.for_table(name, fields) {
            Ok(_) => panic!("expected for_table({name:?}, {fields:?}) to fail"),
            Err(e) => e,
        }
    }

    #[test]
    fn test_nul_byte_in_table_name_rejected() {
        let callbacks = empty_callbacks();
        let err = expect_for_table_err(&callbacks, "t\0bad", &["id"]);
        let msg = format!("{:#}", err);
        assert!(msg.contains("table name"), "got: {msg}");
        assert!(msg.contains("NUL byte"), "got: {msg}");
    }

    #[test]
    fn test_nul_byte_in_field_name_rejected() {
        let callbacks = empty_callbacks();
        let err = expect_for_table_err(&callbacks, "t", &["id", "bad\0col"]);
        let msg = format!("{:#}", err);
        assert!(msg.contains("field name 'bad\0col'"), "got: {msg}");
        assert!(msg.contains("table 't'"), "got: {msg}");
        assert!(msg.contains("NUL byte"), "got: {msg}");
    }

    #[test]
    fn test_read_cell_missing_is_an_error() {
        // A callback-backed table with no read_cell hook is a configuration
        // error: the cell-pull contract is unsatisfiable.
        let callbacks = Callbacks {
            table_begin: None,
            read_cell: None,
            destroy_cell: None,
            table_end: None,
            usr_data: std::ptr::null_mut(),
        };
        let bound = callbacks.for_table("t", &["id"]).unwrap();
        let err = match bound.read_cell(0, 0) {
            Ok(_) => panic!("expected read_cell to fail without a read_cell hook"),
            Err(e) => e,
        };
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("no read_cell callback was provided"),
            "got: {msg}"
        );
        assert!(msg.contains("table 't'"), "got: {msg}");
    }

    static DESTROY_COUNT: AtomicUsize = AtomicUsize::new(0);

    // Returns an owned C string as a TEXT cell for the first two rows, then
    // signals end-of-table. The CString is leaked into the FFI cell on the
    // assumption that `destroy_cell_free` reclaims it.
    unsafe extern "C" fn read_cell_text(
        _table: *const c_char,
        row: usize,
        _col: usize,
        _field: *const c_char,
        out_cell: *mut FfiCell,
        _usr_data: *mut c_void,
    ) -> i32 {
        if row >= 2 {
            return END_OF_TABLE;
        }
        let owned = CString::new(format!("value-{row}")).unwrap();
        let out = unsafe { &mut *out_cell };
        out.kind = VALUE_TEXT;
        out.payload = FfiCellPayload {
            text: owned.into_raw(),
        };
        SUCCESS
    }

    unsafe extern "C" fn destroy_cell_free(cell: *mut FfiCell, _usr_data: *mut c_void) {
        let cell = unsafe { &*cell };
        if cell.kind == VALUE_TEXT {
            // Reclaim the CString leaked by `read_cell_text`.
            unsafe { drop(CString::from_raw(cell.payload.text as *mut c_char)) };
        }
        DESTROY_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn test_destroy_cell_fires_once_per_successful_cell() {
        DESTROY_COUNT.store(0, Ordering::SeqCst);
        let callbacks = Callbacks {
            table_begin: None,
            read_cell: Some(read_cell_text),
            destroy_cell: Some(destroy_cell_free),
            table_end: None,
            usr_data: std::ptr::null_mut(),
        };
        let bound = callbacks.for_table("t", &["v"]).unwrap();

        // Each successful read_cell hands back exactly one destroy_cell call.
        for row in 0..2 {
            match bound.read_cell(row, 0).unwrap() {
                CellResult::Cell(Cell::Text(text)) => assert_eq!(text, format!("value-{row}")),
                _ => panic!("expected a text cell for row {row}"),
            }
        }
        assert_eq!(DESTROY_COUNT.load(Ordering::SeqCst), 2);

        // LCH_END_OF_TABLE must not invoke destroy_cell: out_cell is ignored.
        match bound.read_cell(2, 0).unwrap() {
            CellResult::EndOfTable => {}
            _ => panic!("expected end of table"),
        }
        assert_eq!(DESTROY_COUNT.load(Ordering::SeqCst), 2);
    }

    unsafe extern "C" fn empty_table_begin(_table: *const c_char, _usr_data: *mut c_void) -> i32 {
        END_OF_TABLE
    }

    #[test]
    fn test_table_begin_reports_empty_table() {
        // read_cell is missing and table_end fails, so with_table() returns an
        // error if it calls either of them.
        let callbacks = Callbacks {
            table_begin: Some(empty_table_begin),
            read_cell: None,
            destroy_cell: None,
            table_end: Some(fail_table_end),
            usr_data: std::ptr::null_mut(),
        };

        let mut loaded = false;
        let result = callbacks
            .with_table("t", &["id"], |_| {
                loaded = true;
                Ok(())
            })
            .unwrap();

        assert!(result.is_none());
        assert!(!loaded);
    }

    /// Count the call in the `AtomicUsize` that `usr_data` points to.
    unsafe extern "C" fn counting_table_end(_table: *const c_char, usr_data: *mut c_void) -> i32 {
        let calls = unsafe { &*(usr_data as *const AtomicUsize) };
        calls.fetch_add(1, Ordering::SeqCst);
        SUCCESS
    }

    #[test]
    fn test_with_table_calls_table_end_when_load_fails() {
        let table_end_calls = AtomicUsize::new(0);
        let callbacks = Callbacks {
            table_begin: None,
            read_cell: None,
            destroy_cell: None,
            table_end: Some(counting_table_end),
            usr_data: &table_end_calls as *const AtomicUsize as *mut c_void,
        };

        let result: Result<Option<()>> =
            callbacks.with_table("t", &["id"], |_| bail!("load failed"));

        let msg = format!("{:#}", result.unwrap_err());
        assert!(msg.contains("load failed"), "got: {msg}");
        assert_eq!(table_end_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_with_table_skips_load_and_table_end_when_table_begin_fails() {
        let table_end_calls = AtomicUsize::new(0);
        let callbacks = Callbacks {
            table_begin: Some(fail_table_begin),
            read_cell: None,
            destroy_cell: None,
            table_end: Some(counting_table_end),
            usr_data: &table_end_calls as *const AtomicUsize as *mut c_void,
        };

        let mut loaded = false;
        let result = callbacks.with_table("t", &["id"], |_| {
            loaded = true;
            Ok(())
        });

        let msg = format!("{:#}", result.unwrap_err());
        assert!(
            msg.contains("table_begin callback returned failure"),
            "got: {msg}"
        );
        assert!(!loaded);
        assert_eq!(table_end_calls.load(Ordering::SeqCst), 0);
    }
}
