//! Lenient readers over sealed JSON evidence. A missing or wrongly typed field is `None`, which
//! every caller treats as a failed check with the field named. It is never read as zero.

use std::path::Path;

use serde_json::Value;

pub fn at<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
	path.split('.').try_fold(value, |inner, key| inner.get(key))
}

pub fn num(value: &Value, path: &str) -> Option<f64> {
	at(value, path)?.as_f64()
}

pub fn text<'a>(value: &'a Value, path: &str) -> Option<&'a str> {
	at(value, path)?.as_str()
}

pub fn flag(value: &Value, path: &str) -> Option<bool> {
	at(value, path)?.as_bool()
}

pub fn list<'a>(value: &'a Value, path: &str) -> Option<&'a Vec<Value>> {
	at(value, path)?.as_array()
}

/// A field as it is shown in a check's detail: its compact JSON, or `missing`.
pub fn show(value: &Value, path: &str) -> String {
	at(value, path).map_or_else(|| "missing".to_owned(), Value::to_string)
}

pub fn read(path: &Path) -> Result<Value, String> {
	let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
	let text =
		std::str::from_utf8(&bytes).map_err(|error| format!("{}: {error}", path.display()))?;
	crate::exact::parse(text).map_err(|error| format!("{}: {error}", path.display()))
}

/// The file's JSON, or `None` when it is absent or unreadable. For optional gate inputs, where
/// absence fails the condition that needs the file.
pub fn read_optional(path: &Path) -> Option<Value> {
	read(path).ok()
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[test]
	fn a_missing_or_mistyped_field_is_none_not_zero() {
		let value = json!({"work": {"errors": 0, "rate": "fast"}});
		assert_eq!(num(&value, "work.errors"), Some(0.0));
		assert_eq!(num(&value, "work.rate"), None);
		assert_eq!(num(&value, "work.incomplete"), None);
		assert_eq!(show(&value, "work.incomplete"), "missing");
	}
}
