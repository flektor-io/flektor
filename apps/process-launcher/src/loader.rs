//! Owns the dynamic-loading boundary for the private managed process Host launcher.
//!
//! The library path is resolved from the launcher's canonical executable directory. The loaded
//! library remains alive through every ABI call. Output buffers use the library's allocator and
//! are released through its matching free function; no Rust-owned pointer crosses the ABI.

use libloading::Library;
use std::env;
use std::ffi::OsStr;
use std::fs;
use std::path::PathBuf;
use std::ptr::null_mut;
use std::slice;
use std::str::from_utf8;

const ABI_MAJOR: u32 = 2;
const MINIMUM_ABI_MINOR: u32 = 4;
const MAX_ABI_BUFFER_BYTES: usize = 64 * 1024;
const MANAGED_PROCESS_ARGUMENT: &str = "__managed-loopback-host";

#[cfg(target_os = "macos")]
const LOOPBACK_LIBRARY_NAME: &str = "libflektor_host_loopback.dylib";
#[cfg(all(unix, not(target_os = "macos")))]
const LOOPBACK_LIBRARY_NAME: &str = "libflektor_host_loopback.so";
#[cfg(target_os = "windows")]
const LOOPBACK_LIBRARY_NAME: &str = "flektor_host_loopback.dll";
#[cfg(not(any(target_os = "macos", target_os = "windows", unix)))]
compile_error!("flektor-process-host supports only macOS, Linux, and Windows");

type BridgeInfo = unsafe extern "C" fn(*mut LoopbackBuffer, *mut LoopbackBuffer) -> i32;
type BufferFree = unsafe extern "C" fn(*mut LoopbackBuffer);
type ProcessHostRun = unsafe extern "C" fn(*mut LoopbackBuffer) -> i32;

#[repr(C)]
struct LoopbackBuffer {
    data: *mut u8,
    len: usize,
}

impl Default for LoopbackBuffer {
    fn default() -> Self {
        Self {
            data: null_mut(),
            len: 0,
        }
    }
}

pub(super) fn run() -> Result<(), String> {
    if !accepts_managed_argument() {
        return Err(format!(
            "expected exactly one {MANAGED_PROCESS_ARGUMENT} argument"
        ));
    }

    let library_path = sibling_library_path()?;
    // SAFETY: the SDK verifies the sibling artifact's digest before launching this executable;
    // canonicalization pins the load to that executable directory rather than PATH or an env var.
    let library = unsafe { Library::new(&library_path) }
        .map_err(|_| "unable to load the Flektor loopback library".to_owned())?;
    let free_buffer = required_symbol::<BufferFree>(
        &library,
        b"flektor_loopback_host_buffer_free\0",
        "Flektor loopback library is missing its buffer release function",
    )?;
    let bridge_info = required_symbol::<BridgeInfo>(
        &library,
        b"flektor_loopback_host_info\0",
        "Flektor loopback library is missing its identity function",
    )?;
    verify_bridge_identity(bridge_info, free_buffer)?;
    let process_host_run = required_symbol::<ProcessHostRun>(
        &library,
        b"flektor_loopback_process_host_run\0",
        "Flektor loopback library does not support process Host mode",
    )?;

    let mut error = LoopbackBuffer::default();
    // SAFETY: `error` is a valid, uniquely borrowed output object with the ABI's null/zero
    // initialization. The library remains loaded, and its ffi_guard contains panics.
    let status = unsafe { process_host_run(&mut error) };
    let message = copy_buffer(&error)
        .and_then(decode_utf8_buffer)
        .map_err(str::to_owned);
    // SAFETY: `error` was initialized by this call and any allocation belongs to the library;
    // calling its matching free function releases it exactly once before the library is dropped.
    unsafe { free_buffer(&mut error) };
    if status == 0 {
        return Ok(());
    }
    let message = message?;
    if message.is_empty() {
        Err(format!("managed process Host failed with status {status}"))
    } else {
        Err(message)
    }
}

fn accepts_managed_argument() -> bool {
    let mut arguments = env::args_os().skip(1);
    arguments.next().as_deref() == Some(OsStr::new(MANAGED_PROCESS_ARGUMENT))
        && arguments.next().is_none()
}

fn sibling_library_path() -> Result<PathBuf, String> {
    let executable = env::current_exe()
        .map_err(|_| "unable to resolve the Flektor process launcher path".to_owned())?;
    let executable = fs::canonicalize(executable)
        .map_err(|_| "unable to canonicalize the Flektor process launcher path".to_owned())?;
    let directory = executable
        .parent()
        .ok_or_else(|| "Flektor process launcher has no executable directory".to_owned())?;
    let directory = fs::canonicalize(directory)
        .map_err(|_| "unable to canonicalize the Flektor process launcher directory".to_owned())?;
    let library = fs::canonicalize(directory.join(LOOPBACK_LIBRARY_NAME)).map_err(|_| {
        "Flektor loopback library is missing beside the process launcher".to_owned()
    })?;
    if library.parent() != Some(directory.as_path()) {
        return Err("Flektor loopback library must be beside the process launcher".to_owned());
    }
    Ok(library)
}

fn verify_bridge_identity(bridge_info: BridgeInfo, free_buffer: BufferFree) -> Result<(), String> {
    let mut info = LoopbackBuffer::default();
    let mut error = LoopbackBuffer::default();
    // SAFETY: both output objects are valid, unique, and initialized; the library remains loaded
    // for this call and its ffi_guard contains panics at the C ABI boundary.
    let status = unsafe { bridge_info(&mut info, &mut error) };
    let copied_info = copy_buffer(&info);
    let copied_error = copy_buffer(&error).and_then(decode_utf8_buffer);
    // SAFETY: both buffers were initialized by the ABI call and must be freed by the same library.
    unsafe {
        free_buffer(&mut info);
        free_buffer(&mut error);
    }
    if status != 0 {
        let message = copied_error.map_err(str::to_owned)?;
        return Err(if message.is_empty() {
            "Flektor loopback library rejected its identity request".to_owned()
        } else {
            message
        });
    }
    let info = copied_info.map_err(str::to_owned)?;
    let major = json_u32_field(&info, b"abiVersion");
    let minor = json_u32_field(&info, b"abiMinor");
    if major != Some(ABI_MAJOR) || minor.is_none_or(|value| value < MINIMUM_ABI_MINOR) {
        return Err(
            "Flektor loopback library ABI is incompatible with the process launcher".to_owned(),
        );
    }
    Ok(())
}

fn required_symbol<T: Copy>(
    library: &Library,
    name: &'static [u8],
    failure: &'static str,
) -> Result<T, String> {
    // SAFETY: `name` is a static NUL-terminated ABI symbol and `T` is its declared C signature.
    // The caller keeps `library` alive until after invoking the copied function pointer.
    let symbol = unsafe { library.get::<T>(name) }.map_err(|_| failure.to_owned())?;
    Ok(*symbol)
}

fn copy_buffer(buffer: &LoopbackBuffer) -> Result<Vec<u8>, &'static str> {
    if buffer.len > MAX_ABI_BUFFER_BYTES {
        return Err("Flektor loopback library returned an oversized ABI buffer");
    }
    if buffer.len == 0 {
        return Ok(Vec::new());
    }
    if buffer.data.is_null() {
        return Err("Flektor loopback library returned an invalid ABI buffer");
    }
    // SAFETY: the ABI contract pairs this non-null pointer with `len` readable bytes until the
    // matching library free call; the size bound also keeps the slice within isize::MAX.
    let bytes = unsafe { slice::from_raw_parts(buffer.data, buffer.len) };
    Ok(bytes.to_vec())
}

fn decode_utf8_buffer(bytes: Vec<u8>) -> Result<String, &'static str> {
    String::from_utf8(bytes).map_err(|_| "Flektor loopback library returned invalid UTF-8")
}

fn json_u32_field(document: &[u8], field: &[u8]) -> Option<u32> {
    let mut pattern = Vec::with_capacity(field.len() + 2);
    pattern.push(b'"');
    pattern.extend_from_slice(field);
    pattern.push(b'"');
    let mut search_from = 0;
    let mut value = None;
    while search_from + pattern.len() <= document.len() {
        let Some(relative_offset) = document[search_from..]
            .windows(pattern.len())
            .position(|window| window == pattern)
        else {
            break;
        };
        let offset = relative_offset + search_from;
        if is_escaped_quote(document, offset) {
            search_from = offset + pattern.len();
            continue;
        }
        let mut cursor = offset + pattern.len();
        skip_json_whitespace(document, &mut cursor);
        if document.get(cursor) != Some(&b':') {
            search_from = offset + pattern.len();
            continue;
        }
        cursor += 1;
        skip_json_whitespace(document, &mut cursor);
        let digits_start = cursor;
        while document.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        if cursor == digits_start
            || !matches!(
                document.get(cursor),
                Some(b',')
                    | Some(b'}')
                    | Some(b' ')
                    | Some(b'\n')
                    | Some(b'\r')
                    | Some(b'\t')
                    | None
            )
        {
            return None;
        }
        if value.is_some() {
            return None;
        }
        value = from_utf8(&document[digits_start..cursor])
            .ok()?
            .parse()
            .ok();
        search_from = offset + pattern.len();
    }
    value
}

fn is_escaped_quote(document: &[u8], quote: usize) -> bool {
    let backslashes = document[..quote]
        .iter()
        .rev()
        .take_while(|byte| **byte == b'\\')
        .count();
    backslashes % 2 == 1
}

fn skip_json_whitespace(document: &[u8], cursor: &mut usize) {
    while document
        .get(*cursor)
        .is_some_and(|byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'))
    {
        *cursor += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::{ABI_MAJOR, MINIMUM_ABI_MINOR, json_u32_field};

    #[test]
    fn reads_numeric_abi_fields_from_the_bridge_identity() {
        // Arrange
        let identity = br#"{"bridge":"flektor.core-bridge","abiVersion":2,"abiMinor":4}"#;

        // Act
        let major = json_u32_field(identity, b"abiVersion");
        let minor = json_u32_field(identity, b"abiMinor");

        // Assert
        assert_eq!(major, Some(ABI_MAJOR));
        assert_eq!(minor, Some(MINIMUM_ABI_MINOR));
    }

    #[test]
    fn rejects_missing_duplicate_escaped_and_non_numeric_abi_fields() {
        // Arrange
        let missing = br#"{"abiMinor":4}"#;
        let duplicate = br#"{"abiVersion":2,"abiVersion":2}"#;
        let escaped = br#"{"description":"\"abiVersion\":9","abiVersion":2}"#;
        let non_numeric = br#"{"abiVersion":"2"}"#;

        // Act
        let missing_value = json_u32_field(missing, b"abiVersion");
        let duplicate_value = json_u32_field(duplicate, b"abiVersion");
        let escaped_value = json_u32_field(escaped, b"abiVersion");
        let non_numeric_value = json_u32_field(non_numeric, b"abiVersion");

        // Assert
        assert_eq!(missing_value, None);
        assert_eq!(duplicate_value, None);
        assert_eq!(escaped_value, Some(2));
        assert_eq!(non_numeric_value, None);
    }
}
