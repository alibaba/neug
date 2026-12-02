use std::{ptr, ptr::NonNull, slice, str};

use crate::sys;

use crate::{Error, Result, StatusCode};

pub(crate) fn input(bytes: &[u8]) -> sys::neug_string_view {
    sys::neug_string_view {
        data: if bytes.is_empty() {
            ptr::null()
        } else {
            bytes.as_ptr().cast()
        },
        size: bytes.len(),
    }
}

pub(crate) fn status(
    call: impl FnOnce(*mut *mut sys::neug_error) -> sys::neug_status,
) -> Result<()> {
    let mut error = ptr::null_mut();
    let status = call(&mut error);
    let message = if error.is_null() {
        None
    } else {
        // SAFETY: fallible C calls transfer ownership of any populated error.
        let view = unsafe { sys::neug_error_message(error) };
        // SAFETY: C guarantees the view lives until the error is destroyed below.
        let message = unsafe { bytes(view, &error) }
            .ok()
            .map(|message| String::from_utf8_lossy(message).into_owned());
        // SAFETY: this is the original allocated error handle.
        unsafe { sys::neug_error_destroy(&mut error) };
        message
    };
    if status == sys::NEUG_OK as i32 {
        Ok(())
    } else {
        Err(Error::Engine {
            code: StatusCode(status),
            message,
        })
    }
}

pub(crate) fn output<T: Default>(
    call: impl FnOnce(*mut T, *mut *mut sys::neug_error) -> sys::neug_status,
) -> Result<T> {
    let mut out = T::default();
    status(|error| call(&mut out, error))?;
    Ok(out)
}

pub(crate) fn handle<T>(
    call: impl FnOnce(*mut *mut T, *mut *mut sys::neug_error) -> sys::neug_status,
) -> Result<NonNull<T>> {
    let mut out = ptr::null_mut();
    status(|error| call(&mut out, error))?;
    NonNull::new(out).ok_or(Error::InvalidResult(
        "NeuG returned a NULL handle on success",
    ))
}

pub(crate) fn owned_text(
    call: impl FnOnce(*mut *mut sys::neug_string, *mut *mut sys::neug_error) -> sys::neug_status,
) -> Result<String> {
    let mut raw = handle(call)?.as_ptr();
    // SAFETY: raw is owned here and C keeps this view valid until destroy.
    let result = unsafe { text(sys::neug_string_data(raw), &raw) }.map(str::to_owned);
    // SAFETY: result has copied the text, and raw is the original C handle.
    unsafe { sys::neug_string_destroy(&mut raw) };
    result
}

/// The C view must refer to immutable initialized bytes owned by `owner`.
unsafe fn bytes<T>(view: sys::neug_string_view, _owner: &T) -> Result<&[u8]> {
    if view.size == 0 {
        return Ok(&[]);
    }
    if view.data.is_null() || view.size > isize::MAX as usize {
        return Err(Error::InvalidResult("NeuG returned an invalid string view"));
    }
    // SAFETY: the C view is valid by contract and its lifetime is tied to `owner`.
    Ok(unsafe { slice::from_raw_parts(view.data.cast(), view.size) })
}

/// The C view must refer to immutable initialized bytes owned by `owner`.
pub(crate) unsafe fn text<T>(view: sys::neug_string_view, owner: &T) -> Result<&str> {
    // SAFETY: the caller guarantees the C view is valid for the owner's lifetime.
    str::from_utf8(unsafe { bytes(view, owner) }?).map_err(Error::Utf8)
}
