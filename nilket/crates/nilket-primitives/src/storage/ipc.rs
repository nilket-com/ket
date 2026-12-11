use arrow::ipc::root_as_message;
use std::io::{Error, ErrorKind};

/// Validate borrowed IPC message spans before Arrow's reader allocates buffers
/// from a declared metadata length. EOF and an explicit end marker retain the
/// stream reader's existing semantics; bytes after the first end marker are not
/// interpreted as another stream.
pub(crate) fn validate_ipc_stream_envelope(bytes: &[u8]) -> std::io::Result<()> {
	let invalid = |message: &'static str| Error::new(ErrorKind::InvalidData, message);
	let mut offset = 0_usize;
	while offset < bytes.len() {
		let Some((start, metadata_len)) = read_message_prefix(bytes, &mut offset)
			.map_err(|error| Error::new(ErrorKind::InvalidData, error))?
		else {
			return Ok(());
		};
		let end = start
			.checked_add(metadata_len)
			.ok_or_else(|| invalid("arrow metadata length overflow"))?;
		if end > bytes.len() {
			return Err(invalid("arrow metadata extends past stream"));
		}
		let message = root_as_message(&bytes[start..end]).map_err(|error| {
			Error::new(
				ErrorKind::InvalidData,
				format!("arrow message flatbuffer parse: {error}"),
			)
		})?;
		let body_len = usize::try_from(message.bodyLength())
			.map_err(|_| invalid("negative arrow message body length"))?;
		let body_end = end
			.checked_add(body_len)
			.ok_or_else(|| invalid("arrow body length overflow"))?;
		// Bound before alignment arithmetic: an untrusted body length must not
		// overflow the padding helper or cause a reader allocation.
		if body_end > bytes.len() {
			return Err(invalid("arrow message body extends past stream"));
		}
		offset = body_end
			.checked_add(pad_to_alignment(8, body_len))
			.ok_or_else(|| invalid("arrow body padding overflow"))?;
		if offset > bytes.len() {
			return Err(invalid("arrow message padding extends past stream"));
		}
	}
	Ok(())
}

pub(crate) fn read_message_prefix(
	bytes: &[u8],
	offset: &mut usize,
) -> std::io::Result<Option<(usize, usize)>> {
	if bytes.len().saturating_sub(*offset) < 4 {
		return Err(Error::new(
			ErrorKind::UnexpectedEof,
			"arrow stream truncated before message prefix",
		));
	}
	let first = u32::from_le_bytes(bytes[*offset..*offset + 4].try_into().expect("fixed width"));
	*offset += 4;
	let metadata_len = if first == u32::MAX {
		if bytes.len().saturating_sub(*offset) < 4 {
			return Err(Error::new(
				ErrorKind::UnexpectedEof,
				"arrow stream truncated before continuation length",
			));
		}
		let len = u32::from_le_bytes(bytes[*offset..*offset + 4].try_into().expect("fixed width"));
		*offset += 4;
		len as usize
	} else {
		first as usize
	};
	if metadata_len == 0 {
		return Ok(None);
	}
	Ok(Some((*offset, metadata_len)))
}

pub(crate) fn pad_to_alignment(alignment: usize, len: usize) -> usize {
	let mask = alignment - 1;
	((len + mask) & !mask) - len
}
