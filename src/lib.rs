use std::ffi::{CString, c_char, c_void};
use std::path::PathBuf;

use crate::ffi::{
    FAILURE, FfiBuffer, FfiField, SUCCESS, cstr_arg, ffi_guard, injected_fields_from_ffi, null_arg,
    patch_arg, string_out,
};

pub mod block;
mod callbacks;
pub mod cell;
mod changelog;
pub mod config;
pub mod delete;
pub mod delta;
pub mod event;
mod ffi;
pub mod head;
pub mod insert;
mod logger;
pub mod patch;
mod proto;
pub mod record;
mod recorder;
pub mod reported;
pub mod spool;
pub mod sql;
pub mod state;
pub mod stats;
pub mod storage;
pub mod table;
pub mod truncate;
pub mod update;
pub mod utils;
pub mod wire;

/// Install a logger for the unit tests in this crate, before any test runs.
/// Reads the `LEECH2_LOG` env var, same as the CLI and the integration tests.
/// Run `cargo test -- --nocapture` to see the output; libtest only replays
/// captured output for failing tests.
///
/// Runs before the Rust runtime is fully initialized, hence `unsafe`; the body
/// stays limited to installing the logger.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init_test_logging() {
    let _ = env_logger::Builder::from_env(env_logger::Env::new().filter("LEECH2_LOG"))
        .is_test(true)
        .try_init();
}

/// Install or replace the log callback.
///
/// The first call installs the global logger; subsequent calls atomically swap
/// the callback and `user_data`. After a swap, the old callback is no longer
/// invoked, but the library does not free or otherwise touch the previous
/// `user_data` -- the program that called `lch_log_init` owns its lifetime
/// and must release it if needed.
///
/// Safe to call concurrently from multiple threads. Once installed, the
/// callback itself may be invoked from any thread (including in parallel),
/// so both `callback` and `user_data` must be thread-safe.
///
/// # Safety
/// `callback` must be a valid function pointer; passing NULL returns `LCH_FAILURE`.
/// `user_data` must remain valid until either the callback is replaced by a
/// later `lch_log_init` call or the process exits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_log_init(
    callback: Option<unsafe extern "C" fn(i32, *const c_char, *mut c_void)>,
    user_data: *mut c_void,
) -> i32 {
    ffi_guard("lch_log_init", FAILURE, || {
        let Some(callback) = callback else {
            return FAILURE;
        };
        logger::init(callback, user_data);
        SUCCESS
    })
}

/// Return a pointer to a static, null-terminated string containing the
/// library version (e.g. "4.1.3"). The pointer is valid for the lifetime
/// of the process and must not be freed.
#[unsafe(no_mangle)]
pub extern "C" fn lch_version() -> *const c_char {
    static VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\0");
    VERSION.as_ptr() as *const c_char
}

/// # Safety
/// `work_dir` must be a valid, non-null, null-terminated C string.
/// Returns a config handle on success, or NULL on failure.
/// The caller must free the returned handle with `lch_deinit`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_init(work_dir: *const c_char) -> *mut config::Config {
    ffi_guard("lch_init", std::ptr::null_mut(), || {
        let Some(work_dir) = (unsafe { cstr_arg("lch_init", "work_dir", work_dir) }) else {
            return std::ptr::null_mut();
        };
        let path = PathBuf::from(work_dir);

        log::debug!("lch_init(work_dir={})", path.display());

        match crate::config::Config::load(&path) {
            Ok(config) => Box::into_raw(Box::new(config)),
            Err(e) => {
                log::error!("lch_init(): {}", e);
                std::ptr::null_mut()
            }
        }
    })
}

/// # Safety
/// `config` must be a valid pointer returned by `lch_init`, or NULL (no-op).
/// After calling this function, the config pointer is invalid and must not be used.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_deinit(config: *mut config::Config) {
    ffi_guard("lch_deinit", (), || {
        if !config.is_null() {
            unsafe {
                drop(Box::from_raw(config));
            }
        }
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
/// `callbacks` may be NULL, or a valid pointer to an `lch_callbacks_t`
/// whose function pointers (if non-NULL) are valid `extern "C"` functions
/// and whose `usr_data` pointer remains valid for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_block_create(
    config: *const config::Config,
    callbacks: *const callbacks::Callbacks,
) -> i32 {
    ffi_guard("lch_block_create", FAILURE, || {
        if null_arg("lch_block_create", "config", config) {
            return FAILURE;
        }

        let rust_callbacks = (!callbacks.is_null()).then(|| unsafe { &*callbacks });

        let config = unsafe { &*config };
        match block::Block::create(config, rust_callbacks) {
            Ok(_) => SUCCESS,
            Err(e) => {
                log::error!("lch_block_create(): {:#}", e);
                FAILURE
            }
        }
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
/// `stream` must be a valid, non-null, null-terminated C string.
/// `callbacks` must be a valid, non-null pointer to an `lch_callbacks_t`
/// whose function pointers (if non-NULL) are valid `extern "C"` functions
/// and whose `usr_data` pointer remains valid for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_events_spool(
    config: *const config::Config,
    stream: *const c_char,
    callbacks: *const callbacks::Callbacks,
) -> i32 {
    ffi_guard("lch_events_spool", FAILURE, || {
        if null_arg("lch_events_spool", "config", config) {
            return FAILURE;
        }
        let Some(stream) = (unsafe { cstr_arg("lch_events_spool", "stream", stream) }) else {
            return FAILURE;
        };
        if null_arg("lch_events_spool", "callbacks", callbacks) {
            return FAILURE;
        }

        let config = unsafe { &*config };
        let callbacks = unsafe { &*callbacks };
        match spool::record(config, &stream, callbacks) {
            Ok(()) => SUCCESS,
            Err(e) => {
                log::error!("lch_events_spool(): {:#}", e);
                FAILURE
            }
        }
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
/// `last_known` must be a valid, null-terminated C string, or NULL.
/// If NULL, the REPORTED hash is used; if REPORTED does not exist, genesis is used.
/// `out` must be a valid, non-null pointer to an `lch_buffer_t`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_patch_create(
    config: *const config::Config,
    last_known: *const c_char,
    out: *mut FfiBuffer,
) -> i32 {
    ffi_guard("lch_patch_create", FAILURE, || {
        if null_arg("lch_patch_create", "config", config) {
            return FAILURE;
        }
        if null_arg("lch_patch_create", "out", out) {
            return FAILURE;
        }

        let config = unsafe { &*config };

        let state_dir = match config.ensure_state_dir() {
            Ok(dir) => dir,
            Err(e) => {
                log::error!("lch_patch_create(): {:#}", e);
                return FAILURE;
            }
        };

        let hash = if last_known.is_null() {
            let _lock = match storage::lock(&state_dir, false, config.file_mode) {
                Ok(lock) => lock,
                Err(e) => {
                    log::error!("lch_patch_create(): {:#}", e);
                    return FAILURE;
                }
            };
            match reported::load_or_genesis(&state_dir) {
                Ok(hash) => hash,
                Err(e) => {
                    log::error!("lch_patch_create(): Failed to load REPORTED: {:#}", e);
                    return FAILURE;
                }
            }
        } else {
            let Some(hash) = (unsafe { cstr_arg("lch_patch_create", "last_known", last_known) })
            else {
                return FAILURE;
            };
            hash
        };

        let patch = match patch::Patch::create(config, &hash) {
            Ok(patch) => patch,
            Err(e) => {
                log::error!("lch_patch_create(): {:#}", e);
                return FAILURE;
            }
        };

        let buf = match wire::encode_patch(config, &patch) {
            Ok(buf) => buf,
            Err(e) => {
                log::error!("lch_patch_create(): Failed to encode patch: {:#}", e);
                return FAILURE;
            }
        };

        stats::finalize_patch_create(config);

        unsafe { *out = buf.into() };

        SUCCESS
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
/// `patch` must be a valid, non-null pointer to an `lch_buffer_t` whose `data`
/// field points to `len` readable bytes. The bytes may hold anything; a
/// malformed patch is rejected with an error.
/// `injected` must point to `num_injected` valid `lch_field_t` values, or may
/// be NULL when `num_injected` is 0.
/// `out` must be a valid, non-null pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_patch_to_sql(
    config: *const config::Config,
    patch: *const FfiBuffer,
    injected: *const FfiField,
    num_injected: usize,
    out: *mut *mut c_char,
) -> i32 {
    ffi_guard("lch_patch_to_sql", FAILURE, || {
        if null_arg("lch_patch_to_sql", "config", config) {
            return FAILURE;
        }
        if null_arg("lch_patch_to_sql", "out", out) {
            return FAILURE;
        }

        let Some(injected) =
            (unsafe { injected_fields_from_ffi("lch_patch_to_sql", injected, num_injected) })
        else {
            return FAILURE;
        };

        let config = unsafe { &*config };
        let Some(patch) = (unsafe { patch_arg("lch_patch_to_sql", "patch", patch) }) else {
            return FAILURE;
        };

        let sql = match sql::patch_to_sql(config, &patch, &injected) {
            Ok(Some(sql)) => sql,
            Ok(None) => {
                unsafe { *out = std::ptr::null_mut() };
                return SUCCESS;
            }
            Err(e) => {
                log::error!("lch_patch_to_sql(): {:#}", e);
                return FAILURE;
            }
        };

        if !unsafe { string_out("lch_patch_to_sql", sql, out) } {
            return FAILURE;
        }
        SUCCESS
    })
}

/// # Safety
/// `ptr` must be null or a pointer to a null-terminated C string previously
/// returned by the library (e.g. from `lch_patch_to_sql` or `lch_patch_hash`).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_string_free(ptr: *mut c_char) {
    ffi_guard("lch_string_free", (), || {
        if !ptr.is_null() {
            unsafe {
                drop(CString::from_raw(ptr));
            }
        }
    })
}

/// # Safety
/// `patch` must be a valid, non-null pointer to an `lch_buffer_t` whose `data`
/// field points to `len` readable bytes. The bytes may hold anything; a
/// malformed patch is rejected with an error.
/// `out` must be a valid, non-null pointer to a `*mut c_char`. On success it
/// receives a newly allocated, null-terminated string that the caller must
/// release with `lch_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_patch_hash(patch: *const FfiBuffer, out: *mut *mut c_char) -> i32 {
    ffi_guard("lch_patch_hash", FAILURE, || {
        if null_arg("lch_patch_hash", "out", out) {
            return FAILURE;
        }

        let Some(patch) = (unsafe { patch_arg("lch_patch_hash", "patch", patch) }) else {
            return FAILURE;
        };

        if !unsafe { string_out("lch_patch_hash", patch.head, out) } {
            return FAILURE;
        }
        SUCCESS
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
/// `patch` must be a valid, non-null pointer to an `lch_buffer_t` whose `data`
/// field points to `len` readable bytes. The bytes may hold anything; a
/// malformed patch is rejected with an error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_patch_applied(
    config: *const config::Config,
    patch: *const FfiBuffer,
) -> i32 {
    ffi_guard("lch_patch_applied", FAILURE, || {
        if null_arg("lch_patch_applied", "config", config) {
            return FAILURE;
        }

        let config = unsafe { &*config };
        let Some(patch) = (unsafe { patch_arg("lch_patch_applied", "patch", patch) }) else {
            return FAILURE;
        };

        let state_dir = match config.ensure_state_dir() {
            Ok(dir) => dir,
            Err(e) => {
                log::error!("lch_patch_applied(): {:#}", e);
                return FAILURE;
            }
        };

        let _lock = match storage::lock(&state_dir, true, config.file_mode) {
            Ok(lock) => lock,
            Err(e) => {
                log::error!("lch_patch_applied(): {:#}", e);
                return FAILURE;
            }
        };
        if let Err(e) =
            self::reported::save(&state_dir, &patch.head, config.file_mode, config.dry_run)
        {
            log::error!("lch_patch_applied(): Failed to save REPORTED: {:#}", e);
            return FAILURE;
        }

        SUCCESS
    })
}

/// # Safety
/// `config` must be a valid, non-null pointer returned by `lch_init`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_patch_failed(config: *const config::Config) -> i32 {
    ffi_guard("lch_patch_failed", FAILURE, || {
        if null_arg("lch_patch_failed", "config", config) {
            return FAILURE;
        }

        let config = unsafe { &*config };

        let state_dir = match config.ensure_state_dir() {
            Ok(dir) => dir,
            Err(e) => {
                log::error!("lch_patch_failed(): {:#}", e);
                return FAILURE;
            }
        };

        let _lock = match storage::lock(&state_dir, true, config.file_mode) {
            Ok(lock) => lock,
            Err(e) => {
                log::error!("lch_patch_failed(): {:#}", e);
                return FAILURE;
            }
        };
        if let Err(e) = reported::remove(&state_dir, config.dry_run) {
            log::error!("lch_patch_failed(): Failed to remove REPORTED: {:#}", e);
            return FAILURE;
        }

        SUCCESS
    })
}

/// # Safety
/// `buf` must be NULL (no-op) or a valid pointer to an `lch_buffer_t` whose
/// `data` field was previously filled in by the library. A buffer with
/// `data == NULL` is a no-op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn lch_buffer_free(buf: *mut FfiBuffer) {
    ffi_guard("lch_buffer_free", (), || {
        if buf.is_null() {
            return;
        }
        let buf = unsafe { &mut *buf };
        if buf.data.is_null() {
            return;
        }
        unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                buf.data, buf.len,
            )));
        }
        buf.data = std::ptr::null_mut();
        buf.len = 0;
    })
}

#[cfg(test)]
mod tests {
    use std::ffi::c_char;

    use prost::Message;

    use super::{
        FAILURE, SUCCESS, ffi_guard, lch_block_create, lch_buffer_free, lch_deinit,
        lch_events_spool, lch_init, lch_log_init, lch_patch_applied, lch_patch_create,
        lch_patch_failed, lch_patch_hash, lch_patch_to_sql, lch_string_free,
    };
    use crate::callbacks::Callbacks;
    use crate::config::Config;
    use crate::ffi::FfiBuffer;
    use crate::patch::Patch;
    use crate::utils::GENESIS_HASH;

    #[test]
    fn ffi_guard_passes_through_normal_returns() {
        assert_eq!(ffi_guard("test", FAILURE, || 42), 42);
    }

    #[test]
    fn ffi_guard_catches_panics_and_returns_default() {
        let result = ffi_guard("test", FAILURE, || -> i32 { panic!("intentional") });
        assert_eq!(result, FAILURE);
    }

    #[test]
    fn lch_log_init_rejects_null_callback() {
        let result = unsafe { lch_log_init(None, std::ptr::null_mut()) };
        assert_eq!(result, FAILURE);
    }

    #[test]
    fn lch_events_spool_rejects_null_arguments() {
        let config = Config::default();
        let stream = c"alerts".as_ptr();
        let callbacks = Callbacks {
            table_begin: None,
            read_cell: None,
            destroy_cell: None,
            table_end: None,
            usr_data: std::ptr::null_mut(),
        };

        // Each argument is NULL in turn, with the others valid
        let results = unsafe {
            [
                lch_events_spool(std::ptr::null(), stream, &callbacks),
                lch_events_spool(&config, std::ptr::null(), &callbacks),
                lch_events_spool(&config, stream, std::ptr::null()),
            ]
        };
        assert_eq!(results, [FAILURE; 3]);
    }

    #[test]
    fn lch_init_rejects_null_work_dir() {
        let config = unsafe { lch_init(std::ptr::null()) };
        assert!(config.is_null());
    }

    #[test]
    fn patch_and_block_functions_reject_null_arguments() {
        let config = Config::default();
        let no_config: *const Config = std::ptr::null();
        // A well-formed patch, so that only the NULL argument can fail a call.
        let mut encoded = Patch {
            head: GENESIS_HASH.to_string(),
            ..Default::default()
        }
        .encode_to_vec();
        let patch = FfiBuffer {
            data: encoded.as_mut_ptr(),
            len: encoded.len(),
        };
        let mut buffer_out = FfiBuffer {
            data: std::ptr::null_mut(),
            len: 0,
        };
        let mut string_out: *mut c_char = std::ptr::null_mut();

        // Each pointer argument that must not be NULL is NULL in turn, with
        // the others valid
        let results = unsafe {
            [
                lch_block_create(no_config, std::ptr::null()),
                lch_patch_create(no_config, std::ptr::null(), &mut buffer_out),
                lch_patch_create(&config, std::ptr::null(), std::ptr::null_mut()),
                lch_patch_to_sql(no_config, &patch, std::ptr::null(), 0, &mut string_out),
                lch_patch_to_sql(
                    &config,
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    &mut string_out,
                ),
                lch_patch_to_sql(&config, &patch, std::ptr::null(), 0, std::ptr::null_mut()),
                lch_patch_hash(std::ptr::null(), &mut string_out),
                lch_patch_hash(&patch, std::ptr::null_mut()),
                lch_patch_applied(no_config, &patch),
                lch_patch_applied(&config, std::ptr::null()),
                lch_patch_failed(no_config),
            ]
        };
        assert_eq!(results, [FAILURE; 11]);
        assert!(string_out.is_null());
        assert!(buffer_out.data.is_null());

        // The same patch is accepted when nothing is NULL.
        assert_eq!(unsafe { lch_patch_hash(&patch, &mut string_out) }, SUCCESS);
        unsafe { lch_string_free(string_out) };
    }

    #[test]
    fn free_functions_accept_null() {
        unsafe {
            lch_deinit(std::ptr::null_mut());
            lch_buffer_free(std::ptr::null_mut());
            lch_string_free(std::ptr::null_mut());
        }
    }
}
