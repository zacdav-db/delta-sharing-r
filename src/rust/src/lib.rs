//! Minimal native core for Delta Kernel and Arrow C Stream ownership.
//!
//! The exported functions form a small C ABI. They never call the R API,
//! retain an R object, or unwind across the native boundary.
//!
//! `unsafe` here is confined to the unavoidable FFI surface: the `extern "C"`
//! entry points, reading raw pointers R passes in, and the Arrow C Stream ABI.
//! Every `unsafe` block is individually scoped and carries a `// SAFETY:` note;
//! `unsafe_op_in_unsafe_fn` is denied so even the entry points must justify each
//! pointer operation rather than leaning on the function-level `unsafe`.
#![deny(unsafe_op_in_unsafe_fn)]

mod kernel;
mod stream;

use std::ffi::{c_char, c_int, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::NonNull;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;

use crate::kernel::adapter::{CdfReadOptions, SnapshotReadOptions};

const STATUS_OK: c_int = 0;
const STATUS_ERROR: c_int = 1;
const STATUS_PANIC: c_int = 2;

fn write_error(error_buffer: *mut c_char, error_capacity: usize, message: &str) {
    if error_buffer.is_null() || error_capacity == 0 {
        return;
    }

    let sanitized = message.replace('\0', "\\0");
    let bytes = sanitized.as_bytes();
    let mut copy_length = bytes.len().min(error_capacity - 1);
    while !sanitized.is_char_boundary(copy_length) {
        copy_length -= 1;
    }

    // SAFETY: callers provide writable storage of `error_capacity` bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), error_buffer.cast(), copy_length);
        *error_buffer.add(copy_length) = 0;
    }
}

fn clear_error(error_buffer: *mut c_char, error_capacity: usize) {
    if !error_buffer.is_null() && error_capacity > 0 {
        // SAFETY: callers provide writable storage of `error_capacity` bytes.
        unsafe {
            *error_buffer = 0;
        }
    }
}

fn ffi_boundary<F>(error_buffer: *mut c_char, error_capacity: usize, operation: F) -> c_int
where
    F: FnOnce() -> Result<(), String>,
{
    clear_error(error_buffer, error_capacity);
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => STATUS_OK,
        Ok(Err(error)) => {
            write_error(error_buffer, error_capacity, &error);
            STATUS_ERROR
        }
        Err(_) => {
            write_error(
                error_buffer,
                error_capacity,
                "panic contained at native boundary",
            );
            STATUS_PANIC
        }
    }
}

struct ScanInputs {
    location: String,
    columns: Option<Vec<String>>,
    log: Option<stream::PrivateLog>,
}

/// Copy the borrowed C inputs shared by snapshot and CDF readers.
///
/// # Safety
///
/// Non-null string pointers must be NUL-terminated. A non-null projection
/// must contain at least `column_count` readable pointers for this call.
unsafe fn read_scan_inputs(
    table_location: *const c_char,
    session_dir: *const c_char,
    columns: *const *const c_char,
    column_count: usize,
) -> Result<ScanInputs, String> {
    if table_location.is_null() {
        return Err("`table_location` pointer is NULL".to_string());
    }
    // SAFETY: the caller keeps the non-null, terminated location alive.
    let location = unsafe { CStr::from_ptr(table_location) }
        .to_str()
        .map_err(|_| "`table_location` must be valid UTF-8".to_string())?
        .to_owned();
    let log = if session_dir.is_null() {
        None
    } else {
        // SAFETY: the caller keeps this non-null string alive for the call.
        let session = unsafe { CStr::from_ptr(session_dir) }
            .to_str()
            .map_err(|_| "`session_dir` must be valid UTF-8".to_string())?;
        Some(stream::PrivateLog::new(&location, session)?)
    };
    let mut inputs = ScanInputs {
        location,
        columns: None,
        log,
    };
    if column_count == 0 {
        return Ok(inputs);
    }
    if columns.is_null() {
        return Err("`columns` pointer is NULL for a non-empty projection".to_string());
    }
    // SAFETY: the caller provides a readable array of column_count pointers.
    let raw_columns = unsafe { std::slice::from_raw_parts(columns, column_count) };
    let mut projected = Vec::with_capacity(column_count);
    for (index, &column) in raw_columns.iter().enumerate() {
        if column.is_null() {
            return Err(format!("`columns[[{}]]` pointer is NULL", index + 1));
        }
        // SAFETY: non-null entries are terminated strings valid for this call.
        let name = unsafe { CStr::from_ptr(column) }
            .to_str()
            .map_err(|_| format!("`columns[[{}]]` must be valid UTF-8", index + 1))?;
        projected.push(name.to_owned());
    }
    inputs.columns = Some(projected);
    Ok(inputs)
}

/// Populate a nanoarrow-owned ArrowArrayStream from a prepared local Delta table.
///
/// R owns the control plane. A non-null `session_dir` transfers ownership of
/// the private synthetic log. Direct local table scans pass NULL.
///
/// # Safety
///
/// `destination` must point to writable, aligned storage for an uninitialized
/// Arrow C Stream owned by nanoarrow. `table_location`, a non-null `session_dir`,
/// and each column name must be NUL-terminated for the duration of the call.
/// `columns` may be NULL only when `column_count` is zero. `error_buffer`, when
/// non-null, must point to `error_capacity` writable bytes.
#[no_mangle]
pub unsafe extern "C" fn delta_sharing_native_populate_snapshot_stream(
    destination: *mut FFI_ArrowArrayStream,
    table_location: *const c_char,
    session_dir: *const c_char,
    columns: *const *const c_char,
    column_count: usize,
    has_limit: c_int,
    limit: u64,
    batch_size: u32,
    error_buffer: *mut c_char,
    error_capacity: usize,
) -> c_int {
    ffi_boundary(error_buffer, error_capacity, || {
        let destination = NonNull::new(destination)
            .ok_or_else(|| "nanoarrow stream pointer is NULL".to_string())?;
        if !matches!(has_limit, 0 | 1) {
            return Err("`has_limit` must be 0 or 1".to_string());
        }

        // SAFETY: these pointers have the lifetime and layout required above.
        let inputs =
            unsafe { read_scan_inputs(table_location, session_dir, columns, column_count) }?;
        let options = SnapshotReadOptions::try_new(
            inputs.location,
            inputs.columns,
            (has_limit == 1).then_some(limit),
            batch_size as usize,
        )?;
        stream::populate_stream(destination, || {
            let reader = kernel::adapter::snapshot_reader(options)?;
            Ok(stream::record_batch_stream(reader, inputs.log))
        })
    })
}

/// Populate a nanoarrow-owned ArrowArrayStream from a prepared versioned CDF log.
///
/// R has already resolved and validated the inclusive provider bounds and
/// constructed the private local log. This boundary owns only Kernel
/// `TableChanges` and Arrow streaming.
///
/// # Safety
///
/// The pointer and string requirements match
/// `delta_sharing_native_populate_snapshot_stream`. For a nonzero
/// `version_count`, `provider_versions` must point to that many readable doubles.
#[no_mangle]
pub unsafe extern "C" fn delta_sharing_native_populate_cdf_stream(
    destination: *mut FFI_ArrowArrayStream,
    table_location: *const c_char,
    session_dir: *const c_char,
    columns: *const *const c_char,
    column_count: usize,
    start_version: u64,
    end_version: u64,
    provider_versions: *const f64,
    version_count: usize,
    batch_size: u32,
    error_buffer: *mut c_char,
    error_capacity: usize,
) -> c_int {
    ffi_boundary(error_buffer, error_capacity, || {
        let destination = NonNull::new(destination)
            .ok_or_else(|| "nanoarrow stream pointer is NULL".to_string())?;
        // SAFETY: these pointers have the lifetime and layout required above.
        let inputs =
            unsafe { read_scan_inputs(table_location, session_dir, columns, column_count) }?;
        let mut options = CdfReadOptions::try_new(
            inputs.location,
            inputs.columns,
            start_version,
            end_version,
            batch_size as usize,
        )?;
        if version_count > 0 {
            if provider_versions.is_null() {
                return Err("missing provider versions".into());
            }
            // SAFETY: the caller keeps this array alive for the entire call.
            let versions = unsafe { std::slice::from_raw_parts(provider_versions, version_count) };
            options.set_provider_versions(versions)?;
        }
        stream::populate_stream(destination, || {
            let reader = kernel::adapter::cdf_reader(options)?;
            Ok(stream::record_batch_stream(reader, inputs.log))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_diagnostics_are_terminated_at_a_utf8_boundary() {
        let mut bytes = [0xff_u8; 5];
        write_error(bytes.as_mut_ptr().cast(), bytes.len(), "abcé");
        assert_eq!(&bytes[..4], b"abc\0");
        write_error(bytes.as_mut_ptr().cast(), bytes.len(), "a\0b");
        assert_eq!(&bytes, b"a\\0b\0");
    }
}
