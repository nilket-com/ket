use crate::schema::{COLUMN_STATS_HLL_MAX_PRECISION, COLUMN_STATS_HLL_MIN_PRECISION};
use std::io::{Error, ErrorKind};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnStatsHllPayload {
	pub precision: u8,
	pub registers: Vec<u8>,
}

pub fn estimate_hll_distinct_count(hll: &ColumnStatsHllPayload) -> std::io::Result<f64> {
	validate_hll_payload_shape(hll)?;
	let m = hll.registers.len() as f64;
	let alpha = 0.7213 / (1.0 + 1.079 / m);
	let inverse_sum = hll
		.registers
		.iter()
		.map(|register| 2_f64.powi(-i32::from(*register)))
		.sum::<f64>();
	let raw = alpha * m * m / inverse_sum;
	let zero_registers = hll
		.registers
		.iter()
		.filter(|register| **register == 0)
		.count();
	if raw <= 2.5 * m && zero_registers != 0 {
		Ok(m * (m / zero_registers as f64).ln())
	} else {
		Ok(raw)
	}
}

pub(crate) fn hll_register_count(precision: u8) -> std::io::Result<usize> {
	if !(COLUMN_STATS_HLL_MIN_PRECISION..=COLUMN_STATS_HLL_MAX_PRECISION).contains(&precision) {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"CSB HLL precision {precision} outside {}..={}",
				COLUMN_STATS_HLL_MIN_PRECISION, COLUMN_STATS_HLL_MAX_PRECISION
			),
		));
	}
	1_usize
		.checked_shl(u32::from(precision))
		.ok_or_else(|| Error::new(ErrorKind::InvalidData, "CSB HLL register count overflow"))
}

fn validate_hll_payload_shape(hll: &ColumnStatsHllPayload) -> std::io::Result<()> {
	let expected_len = hll_register_count(hll.precision)?;
	if hll.registers.len() != expected_len {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"CSB HLL register count {} does not match precision {}",
				hll.registers.len(),
				hll.precision
			),
		));
	}
	Ok(())
}
