//! Reading evidence JSON with every number exactly as written.
//!
//! An integer that fits 64 bits stays that integer, and a decimal becomes the nearest double.
//! The general-purpose reader's fast decimal path can be one unit in the last place off, which
//! is enough to make a measurement differ from its sealed copy.

use serde_json::{Map, Number, Value};

pub fn parse(text: &str) -> Result<Value, String> {
	let mut reader = Reader {
		bytes: text.as_bytes(),
		text,
		at: 0,
	};
	let value = reader.value(0)?;
	reader.space();
	if reader.at != reader.bytes.len() {
		return Err(reader.error("more than one JSON value"));
	}
	Ok(value)
}

struct Reader<'a> {
	bytes: &'a [u8],
	text: &'a str,
	at: usize,
}

impl Reader<'_> {
	fn error(&self, what: &str) -> String {
		format!("{what} at byte {}", self.at)
	}

	fn space(&mut self) {
		while matches!(self.bytes.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
			self.at += 1;
		}
	}

	fn expect(&mut self, byte: u8) -> Result<(), String> {
		self.space();
		if self.bytes.get(self.at) == Some(&byte) {
			self.at += 1;
			Ok(())
		} else {
			Err(self.error(&format!("expected {:?}", byte as char)))
		}
	}

	fn value(&mut self, depth: usize) -> Result<Value, String> {
		if depth > 256 {
			return Err(self.error("nesting deeper than 256"));
		}
		self.space();
		match self.bytes.get(self.at) {
			Some(b'{') => self.object(depth),
			Some(b'[') => self.array(depth),
			Some(b'"') => self.string().map(Value::String),
			Some(b't') => self.word("true", Value::Bool(true)),
			Some(b'f') => self.word("false", Value::Bool(false)),
			Some(b'n') => self.word("null", Value::Null),
			Some(b'-' | b'0'..=b'9') => self.number(),
			_ => Err(self.error("expected a JSON value")),
		}
	}

	fn word(&mut self, word: &str, value: Value) -> Result<Value, String> {
		if self.text[self.at..].starts_with(word) {
			self.at += word.len();
			Ok(value)
		} else {
			Err(self.error("expected a JSON value"))
		}
	}

	fn object(&mut self, depth: usize) -> Result<Value, String> {
		self.at += 1;
		let mut fields = Map::new();
		self.space();
		if self.bytes.get(self.at) == Some(&b'}') {
			self.at += 1;
			return Ok(Value::Object(fields));
		}
		loop {
			self.space();
			if self.bytes.get(self.at) != Some(&b'"') {
				return Err(self.error("expected a field name"));
			}
			let key = self.string()?;
			self.expect(b':')?;
			fields.insert(key, self.value(depth + 1)?);
			self.space();
			match self.bytes.get(self.at) {
				Some(b',') => self.at += 1,
				Some(b'}') => {
					self.at += 1;
					return Ok(Value::Object(fields));
				}
				_ => return Err(self.error("expected ',' or '}'")),
			}
		}
	}

	fn array(&mut self, depth: usize) -> Result<Value, String> {
		self.at += 1;
		let mut items = Vec::new();
		self.space();
		if self.bytes.get(self.at) == Some(&b']') {
			self.at += 1;
			return Ok(Value::Array(items));
		}
		loop {
			items.push(self.value(depth + 1)?);
			self.space();
			match self.bytes.get(self.at) {
				Some(b',') => self.at += 1,
				Some(b']') => {
					self.at += 1;
					return Ok(Value::Array(items));
				}
				_ => return Err(self.error("expected ',' or ']'")),
			}
		}
	}

	/// The string that starts at the current quote. Escapes are decoded by the general reader.
	fn string(&mut self) -> Result<String, String> {
		let start = self.at;
		let mut at = start + 1;
		let mut escaped = false;
		loop {
			match self.bytes.get(at) {
				None => return Err(self.error("unterminated string")),
				Some(b'\\') => {
					escaped = true;
					at += 2;
				}
				Some(b'"') => break,
				Some(_) => at += 1,
			}
		}
		self.at = at + 1;
		let quoted = &self.text[start..=at];
		if escaped {
			serde_json::from_str(quoted).map_err(|error| format!("string at byte {start}: {error}"))
		} else if quoted.bytes().any(|byte| byte < 0x20) {
			Err(format!("control character in the string at byte {start}"))
		} else {
			Ok(quoted[1..quoted.len() - 1].to_owned())
		}
	}

	fn number(&mut self) -> Result<Value, String> {
		let start = self.at;
		while matches!(
			self.bytes.get(self.at),
			Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
		) {
			self.at += 1;
		}
		let literal = &self.text[start..self.at];
		let malformed = || format!("malformed number {literal:?} at byte {start}");
		// JSON's number grammar is narrower than the parsers': no bare point, no leading plus,
		// no leading zero before another digit.
		let digits = literal.strip_prefix('-').unwrap_or(literal);
		let well_formed = digits.starts_with(|c: char| c.is_ascii_digit())
			&& !(digits.len() > 1
				&& digits.starts_with('0')
				&& digits.as_bytes()[1].is_ascii_digit())
			&& !literal.ends_with(['.', 'e', 'E', '+', '-'])
			&& !literal.contains(".e")
			&& !literal.contains(".E");
		if !well_formed {
			return Err(malformed());
		}
		if !literal.contains(['.', 'e', 'E']) {
			if let Ok(integer) = literal.parse::<u64>() {
				return Ok(Value::from(integer));
			}
			if let Ok(integer) = literal.parse::<i64>() {
				return Ok(Value::from(integer));
			}
		}
		let double: f64 = literal.parse().map_err(|_| malformed())?;
		Number::from_f64(double)
			.map(Value::Number)
			.ok_or_else(malformed)
	}
}

/// A whole number as the frozen reader takes it into arithmetic: a literal of more than 17
/// significant digits is first rounded to 17 (half to even), then becomes the nearest double.
/// Smaller ones are their nearest double.
pub fn as_frozen_reader_double(integer: u64) -> f64 {
	let digits = integer.checked_ilog10().map_or(1, |log| log + 1);
	if digits <= 17 {
		return integer as f64;
	}
	let scale = 10u128.pow(digits - 17);
	let (quotient, remainder) = (u128::from(integer) / scale, u128::from(integer) % scale);
	let up = remainder * 2 > scale || (remainder * 2 == scale && quotient % 2 == 1);
	((quotient + u128::from(up)) * scale) as f64
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[test]
	fn decimals_are_their_nearest_double_and_integers_stay_integers() {
		let value =
			parse(r#"{"a":0.11295290731257325,"b":1796117024811584373,"c":-7,"d":1e3}"#).unwrap();
		assert_eq!(
			value["a"].as_f64(),
			Some("0.11295290731257325".parse::<f64>().unwrap())
		);
		assert_eq!(value["b"].as_u64(), Some(1_796_117_024_811_584_373));
		assert_eq!(value["c"], json!(-7));
		assert_eq!(value["d"].as_f64(), Some(1000.0));
	}

	#[test]
	fn structure_strings_and_escapes_read_as_the_general_reader_reads_them() {
		let text = r#" { "k\n" : [ true , false , null , "a\"bé" , {} , [] ] , "n" : -0.5e-2 } "#;
		assert_eq!(
			parse(text).unwrap(),
			serde_json::from_str::<Value>(text).unwrap()
		);
	}

	#[test]
	fn malformed_input_is_refused() {
		for text in [
			"", "{", "[1,]", "{\"a\":}", "01", "1.", ".5", "+1", "1e", "tru", "1 2", "\"a",
		] {
			assert!(parse(text).is_err(), "{text:?} was accepted");
		}
	}

	#[test]
	fn a_nineteen_digit_time_rounds_to_seventeen_digits_before_it_becomes_a_double() {
		// The nearest double is ...584256; through seventeen digits it is ...584512.
		assert_eq!(
			1_796_117_024_811_584_373u64 as f64,
			1_796_117_024_811_584_256.0
		);
		assert_eq!(
			as_frozen_reader_double(1_796_117_024_811_584_373),
			1_796_117_024_811_584_512.0
		);
		assert_eq!(
			as_frozen_reader_double(1_796_117_014_323_763_014),
			1_796_117_014_323_763_000u64 as f64
		);
		assert_eq!(
			as_frozen_reader_double(3_377_892_111_151_033),
			3_377_892_111_151_033.0
		);
		assert_eq!(as_frozen_reader_double(0), 0.0);
	}
}
