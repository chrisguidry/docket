//! Reading the fields of a task's runs hash.

use std::collections::HashMap;

use crate::error::{Error, Result};

/// The fields of a runs hash whose text docket-rs reads.
const READ_FIELDS: [&str; 13] = [
    "result_key",
    "attempt",
    "error_type",
    "state",
    "when",
    "worker",
    "started_at",
    "completed_at",
    "error",
    "function",
    "generation",
    "waiter_stream",
    "waiter_entry_id",
];

/// A runs hash as text, for reading only.  A field that docket-rs reads must
/// be UTF-8 text, or the hash is unreadable.  Any other field, such as the
/// pickled arguments pydocket writes, has its bytes that are not UTF-8
/// replaced with U+FFFD.
pub(crate) fn runs_text(runs: HashMap<Vec<u8>, Vec<u8>>) -> Result<HashMap<String, String>> {
    runs_fields(runs).map_err(Error::Undecodable)
}

/// [`runs_text`], with the reason a hash is unreadable as text.
pub(crate) fn runs_fields(
    runs: HashMap<Vec<u8>, Vec<u8>>,
) -> std::result::Result<HashMap<String, String>, String> {
    runs.into_iter()
        .map(|(field, value)| {
            // A field name that is not UTF-8 names no field docket reads.
            let field = String::from_utf8_lossy(&field).into_owned();
            let value = if READ_FIELDS.contains(&field.as_str()) {
                String::from_utf8(value)
                    .map_err(|_| format!("its {field:?} field is not UTF-8 text"))?
            } else {
                String::from_utf8_lossy(&value).into_owned()
            };
            Ok((field, value))
        })
        .collect()
}
