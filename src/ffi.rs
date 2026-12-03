//! Internal FFI plumbing: error sentinels, panic guards, repr-C type mirrors,
//! and the conversion helpers used by every `extern "C"` entry point in
//! `lib.rs` and by the callback adapter in `callbacks.rs`.
//!
//! Nothing in this module is part of leech2's Rust public API; the module is
//! declared `mod ffi;` (private) at the crate root.

use std::any::Any;
use std::ffi::{CStr, CString, c_char, c_int};

use crate::cell::Cell;
use crate::proto::patch::Patch;
use crate::sql::InjectedField;
use crate::wire::decode_patch;

/// `LCH_SUCCESS` from `leech2.h`.
pub const SUCCESS: i32 = 0;
/// `LCH_FAILURE` from `leech2.h`.
pub const FAILURE: i32 = -1;
/// `LCH_END_OF_TABLE` from `leech2.h`. `lch_read_cell_cb_t` return code: the
/// row at this index does not exist; iteration for this table stops.
pub const END_OF_TABLE: i32 = 1;
/// `LCH_SKIP_RECORD` from `leech2.h`. `lch_read_cell_cb_t` return code:
/// drop the current row; advance to the next row without consulting any
/// further fields.
pub const SKIP_RECORD: i32 = 2;

/// `LCH_VALUE_NULL` from `leech2.h`. Cell kind tag.
pub const VALUE_NULL: c_int = 0;
/// `LCH_VALUE_TEXT` from `leech2.h`. Cell kind tag.
pub const VALUE_TEXT: c_int = 1;
/// `LCH_VALUE_NUMBER` from `leech2.h`. Cell kind tag.
const VALUE_NUMBER: c_int = 2;
/// `LCH_VALUE_BOOLEAN` from `leech2.h`. Cell kind tag.
const VALUE_BOOLEAN: c_int = 3;

/// `LCH_LOG_ERROR` from `leech2.h`. Log level passed to `lch_log_callback_t`.
pub const LOG_ERROR: i32 = 1;
/// `LCH_LOG_WARN` from `leech2.h`. Log level passed to `lch_log_callback_t`.
pub const LOG_WARN: i32 = 2;
/// `LCH_LOG_INFO` from `leech2.h`. Log level passed to `lch_log_callback_t`.
pub const LOG_INFO: i32 = 3;
/// `LCH_LOG_DEBUG` from `leech2.h`. Log level passed to `lch_log_callback_t`.
pub const LOG_DEBUG: i32 = 4;
/// `LCH_LOG_TRACE` from `leech2.h`. Log level passed to `lch_log_callback_t`.
pub const LOG_TRACE: i32 = 5;

/// Run an FFI body inside `catch_unwind`, returning `default` if a panic is caught.
/// Panicking across an `extern "C"` boundary is undefined behavior, so every FFI
/// entry point routes its body through this guard as a last line of defense.
pub fn ffi_guard<T>(name: &str, default: T, body: impl FnOnce() -> T) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => {
            log::error!(
                "{}: internal panic, returning failure: {}",
                name,
                panic_message(payload.as_ref())
            );
            default
        }
    }
}

/// Extract the message from a panic payload. `panic!` with a literal carries a
/// `&str`, and a formatted `panic!` carries a `String`.
fn panic_message(payload: &(dyn Any + Send)) -> &str {
    let literal: Option<&&str> = payload.downcast_ref();
    if let Some(message) = literal {
        return message;
    }
    let formatted: Option<&String> = payload.downcast_ref();
    if let Some(message) = formatted {
        return message;
    }
    "unknown panic payload"
}

/// Logs and reports a null pointer FFI argument. Returns `true` if `ptr` is
/// null.
///
/// `*mut T` coerces to `*const T` automatically, so this works for both
/// pointer kinds without casts at the call site.
pub fn null_arg<T>(fn_name: &str, arg_name: &str, ptr: *const T) -> bool {
    if ptr.is_null() {
        log::error!("{}(): Bad argument: {} cannot be NULL", fn_name, arg_name);
        return true;
    }
    false
}

/// Validate a required C string FFI argument and copy it into an owned `String`.
///
/// Logs an error and returns `None` if `ptr` is null or the bytes are not UTF-8.
/// Returns an owned `String` rather than a borrow: the caller's pointer is only
/// guaranteed valid for the duration of the FFI call, so handing back a `&str`
/// tied to it would invite a use-after-free if the value were ever stashed.
///
/// # Safety
/// If `ptr` is non-null, it must point to a valid, null-terminated C string.
pub unsafe fn cstr_arg(fn_name: &str, arg_name: &str, ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        log::error!("{}(): Bad argument: {} cannot be NULL", fn_name, arg_name);
        return None;
    }
    match unsafe { CStr::from_ptr(ptr) }.to_str() {
        Ok(s) => Some(s.to_owned()),
        Err(e) => {
            log::error!("{}(): Bad argument: {}: {}", fn_name, arg_name, e);
            None
        }
    }
}

/// Hand `value` to C through the out-parameter `out` as a newly allocated C
/// string, which the receiver frees with `lch_string_free`.
///
/// Logs an error and returns `false`, leaving `*out` untouched, if `value`
/// contains a NUL byte.
///
/// # Safety
/// `out` must be a valid, non-null pointer to a `*mut c_char`.
pub unsafe fn string_out(fn_name: &str, value: String, out: *mut *mut c_char) -> bool {
    match CString::new(value) {
        Ok(cstr) => {
            unsafe { *out = cstr.into_raw() };
            true
        }
        Err(e) => {
            log::error!("{}(): Failed to create CString: {:#}", fn_name, e);
            false
        }
    }
}

/// ABI-compatible mirror of `lch_buffer_t` from `leech2.h`. An owned byte
/// buffer handed across the FFI boundary; freed with `lch_buffer_free`.
#[repr(C)]
pub struct FfiBuffer {
    pub data: *mut u8,
    pub len: usize,
}

impl From<Vec<u8>> for FfiBuffer {
    fn from(buf: Vec<u8>) -> Self {
        let boxed = buf.into_boxed_slice();
        let len = boxed.len();
        let data = Box::into_raw(boxed) as *mut u8;
        FfiBuffer { data, len }
    }
}

/// Decode the patch held by a required `lch_buffer_t` FFI argument.
///
/// Logs an error and returns `None` if `ptr` or its `data` is null, or the
/// bytes are not a valid patch.
///
/// # Safety
/// If `ptr` is non-null, it must point to a valid `lch_buffer_t` whose `data`,
/// if non-null, points to `len` readable bytes.
pub unsafe fn patch_arg(fn_name: &str, arg_name: &str, ptr: *const FfiBuffer) -> Option<Patch> {
    if null_arg(fn_name, arg_name, ptr) {
        return None;
    }
    let buffer = unsafe { &*ptr };
    if null_arg(fn_name, &format!("{}->data", arg_name), buffer.data) {
        return None;
    }
    let data = unsafe { std::slice::from_raw_parts(buffer.data, buffer.len) };
    match decode_patch(data) {
        Ok(patch) => Some(patch),
        Err(e) => {
            log::error!("{}(): Failed to decode {}: {:#}", fn_name, arg_name, e);
            None
        }
    }
}

/// ABI-compatible mirror of `lch_cell_t` from `leech2.h`. Only used to type
/// FFI parameters; the Rust side reads it via [`cell_from_ffi`].
#[repr(C)]
pub union FfiCellPayload {
    pub text: *const c_char,
    pub number: f64,
    /// C `bool`, read as a byte: a Rust `bool` other than 0 or 1 is undefined
    /// behavior, so any nonzero byte is taken as true, as in C.
    pub boolean: u8,
}

#[repr(C)]
pub struct FfiCell {
    pub kind: c_int,
    pub payload: FfiCellPayload,
}

/// Convert an FFI `lch_cell_t` into a domain [`Cell`]. Validates the kind
/// tag, rejects non-finite numbers, and (for TEXT) verifies the pointer is
/// non-null and UTF-8. Logs an error and returns `None` on failure.
///
/// # Safety
/// When `cell.kind == LCH_VALUE_TEXT`, `cell.payload.text` must point to a
/// valid, null-terminated C string. A null pointer is rejected with an
/// error; use `LCH_VALUE_NULL` to represent a null value.
pub unsafe fn cell_from_ffi(fn_name: &str, cell: &FfiCell) -> Option<Cell> {
    match cell.kind {
        VALUE_NULL => Some(Cell::Null),
        VALUE_TEXT => {
            let ptr = unsafe { cell.payload.text };
            let s = unsafe { cstr_arg(fn_name, "cell.text", ptr) }?;
            Some(Cell::Text(s))
        }
        VALUE_NUMBER => match Cell::number(unsafe { cell.payload.number }) {
            Ok(cell) => Some(cell),
            Err(e) => {
                log::error!("{}(): Bad argument: cell.number: {:#}", fn_name, e);
                None
            }
        },
        VALUE_BOOLEAN => Some(Cell::Boolean(unsafe { cell.payload.boolean } != 0)),
        other => {
            log::error!(
                "{}(): Bad argument: cell.kind: unknown kind tag {}",
                fn_name,
                other
            );
            None
        }
    }
}

/// ABI-compatible mirror of `lch_field_t` from `leech2.h`. A named cell, used
/// to pass injected fields to `lch_patch_to_sql`.
#[repr(C)]
pub struct FfiField {
    pub name: *const c_char,
    pub value: FfiCell,
}

/// Convert an array of `count` FFI `lch_field_t` into [`InjectedField`]s.
/// `fields` may be NULL when `count` is 0. Logs an error and returns `None`
/// on failure.
///
/// # Safety
/// When `count` is non-zero, `fields` must point to `count` valid
/// `lch_field_t` values. Each name must be a valid, null-terminated C string,
/// and each value must meet the requirements of [`cell_from_ffi`].
pub unsafe fn injected_fields_from_ffi(
    fn_name: &str,
    fields: *const FfiField,
    count: usize,
) -> Option<Vec<InjectedField>> {
    if count == 0 {
        return Some(Vec::new());
    }
    if null_arg(fn_name, "injected", fields) {
        return None;
    }
    let fields = unsafe { std::slice::from_raw_parts(fields, count) };
    let mut injected = Vec::with_capacity(count);
    for field in fields {
        let name = unsafe { cstr_arg(fn_name, "injected.name", field.name) }?;
        let value = unsafe { cell_from_ffi(fn_name, &field.value) }?;
        match InjectedField::new(&name, value) {
            Ok(field) => injected.push(field),
            Err(e) => {
                log::error!("{}(): Bad argument: {:#}", fn_name, e);
                return None;
            }
        }
    }
    Some(injected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cell_from_ffi_boolean_nonzero_byte_is_true() {
        for (byte, expected) in [(0, false), (1, true), (2, true), (0xFF, true)] {
            let cell = FfiCell {
                kind: VALUE_BOOLEAN,
                payload: FfiCellPayload { boolean: byte },
            };
            let cell = unsafe { cell_from_ffi("test", &cell) };
            assert_eq!(cell, Some(Cell::Boolean(expected)), "byte {byte}");
        }
    }

    fn text_cell(text: *const c_char) -> FfiCell {
        FfiCell {
            kind: VALUE_TEXT,
            payload: FfiCellPayload { text },
        }
    }

    #[test]
    fn test_cell_from_ffi_rejects_invalid_cells() {
        let unknown_kind = FfiCell {
            kind: 99,
            payload: FfiCellPayload { number: 0.0 },
        };
        let null_text = text_cell(std::ptr::null());
        let invalid_utf8 = text_cell(c"\xff".as_ptr());

        for (label, cell) in [
            ("unknown kind", unknown_kind),
            ("NULL text", null_text),
            ("invalid UTF-8", invalid_utf8),
        ] {
            let cell = unsafe { cell_from_ffi("test", &cell) };
            assert_eq!(cell, None, "{label}");
        }
    }

    #[test]
    fn test_injected_fields_from_ffi_rejects_null_pointers() {
        // A NULL array is fine when there are no fields to read.
        let fields = unsafe { injected_fields_from_ffi("test", std::ptr::null(), 0) };
        assert_eq!(fields.map(|fields| fields.len()), Some(0));

        let fields = unsafe { injected_fields_from_ffi("test", std::ptr::null(), 1) };
        assert!(fields.is_none(), "NULL array with a count");

        let unnamed = FfiField {
            name: std::ptr::null(),
            value: text_cell(c"value".as_ptr()),
        };
        let fields = unsafe { injected_fields_from_ffi("test", &unnamed, 1) };
        assert!(fields.is_none(), "NULL field name");
    }

    #[test]
    fn test_panic_message() {
        let literal = std::panic::catch_unwind(|| panic!("literal")).unwrap_err();
        assert_eq!(panic_message(literal.as_ref()), "literal");

        let index = 5;
        let formatted = std::panic::catch_unwind(|| panic!("index {index}")).unwrap_err();
        assert_eq!(panic_message(formatted.as_ref()), "index 5");

        let other = std::panic::catch_unwind(|| std::panic::panic_any(42)).unwrap_err();
        assert_eq!(panic_message(other.as_ref()), "unknown panic payload");
    }
}
