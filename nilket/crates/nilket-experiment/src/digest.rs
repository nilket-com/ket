//! SHA-256 identities of files and bytes.

use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use sha2::{Digest, Sha256};

/// A lowercase hexadecimal SHA-256. The only constructors hash something or validate the text.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Sha256Hex(String);

impl Sha256Hex {
	pub fn parse(text: &str) -> Result<Self, String> {
		let well_formed =
			text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
		if well_formed {
			Ok(Self(text.to_owned()))
		} else {
			Err(format!("not a lowercase sha256: {text:?}"))
		}
	}

	pub fn of_bytes(bytes: &[u8]) -> Self {
		Self(hex(&Sha256::digest(bytes)))
	}

	pub fn of_file(path: &Path) -> io::Result<Self> {
		Self::of_reader(File::open(path)?)
	}

	/// The digest of everything a reader yields: of an open file, the bytes of that file and
	/// of no other that a path might name later.
	pub fn of_reader(mut file: impl Read) -> io::Result<Self> {
		let mut hasher = Sha256::new();
		let mut buffer = vec![0u8; 1 << 16];
		loop {
			let read = file.read(&mut buffer)?;
			if read == 0 {
				break;
			}
			hasher.update(&buffer[..read]);
		}
		Ok(Self(hex(&hasher.finalize())))
	}

	pub fn as_str(&self) -> &str {
		&self.0
	}

	pub fn short(&self) -> &str {
		&self.0[..8]
	}
}

impl fmt::Display for Sha256Hex {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(&self.0)
	}
}

fn hex(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		out.push_str(&format!("{byte:02x}"));
	}
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn hashes_the_empty_input_to_the_known_digest() {
		assert_eq!(
			Sha256Hex::of_bytes(b"").as_str(),
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		);
	}

	#[test]
	fn refuses_text_that_is_not_a_lowercase_digest() {
		assert!(Sha256Hex::parse("abc").is_err());
		assert!(Sha256Hex::parse(&"A".repeat(64)).is_err());
		assert!(Sha256Hex::parse(&"a".repeat(64)).is_ok());
	}
}
