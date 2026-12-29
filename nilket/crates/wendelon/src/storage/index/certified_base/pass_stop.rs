//! The stop of a pass over the whole certified base.
//!
//! A pass is one stretch of work whose length grows with the rows of the base. An orderly close
//! waits for the decision maintenance service under one bound, and a pass that does not look at
//! the stop outlasts it once the base is large enough. Every such pass takes its rows through
//! [`PassStop::computed`] or [`PassStop::awaited`]: a row is handed out as `Ok`, and once the stop
//! is seen the pass gets `Err(Stopped)` in its place. A stopped pass has no result, so none of
//! them can return a part of one.

use tokio::sync::watch::Receiver;

/// How many rows a pass whose row is only computed handles between two looks at the stop.
pub(crate) const STOP_CHECK_ROWS: usize = 1_024;

/// The pass saw the stop. It carries nothing: there is no partial result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stopped;

/// The passes over the whole base, by what they do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pass {
	/// The read-back of the provisional rows before their publication.
	StageReadback,
	/// The hash of the overlap worker's candidate before it is staged.
	OverlapHash,
	/// The hash and aged evidence of a serially built candidate before its report.
	ReportHash,
	/// The aged evidence of a recovered candidate before its report.
	RecoveredReport,
	/// The order, duplicate and evidence checks before a stage's first page.
	StageOrder,
	/// The staged rows hashed against their staged candidate.
	StagedRowsMatch,
	/// The whole active or staged base decoded into memory.
	BaseEntries,
	/// The whole-base collections of a candidate's build.
	BuildCandidate,
	/// The least visible row of a candidate.
	OldestVisible,
	/// The active base hashed against its recorded chunks, once a start.
	ValidateHash,
	/// One stored-copy proof for every row, after an unclean start.
	ValidateStored,
	/// The staged rows hashed before an activation that no published proof covers.
	VerifyStage,
}

#[cfg(test)]
impl Pass {
	pub(crate) const ALL: [Pass; 12] = [
		Pass::StageReadback,
		Pass::OverlapHash,
		Pass::ReportHash,
		Pass::RecoveredReport,
		Pass::StageOrder,
		Pass::StagedRowsMatch,
		Pass::BaseEntries,
		Pass::BuildCandidate,
		Pass::OldestVisible,
		Pass::ValidateHash,
		Pass::ValidateStored,
		Pass::VerifyStage,
	];
}

/// Test-only: one watch for each pass. A test arms the one it wants held at its first row.
#[cfg(test)]
pub(crate) struct PassWatches([super::PassWatch; 12]);

#[cfg(test)]
impl Default for PassWatches {
	fn default() -> Self {
		Self(std::array::from_fn(|_| super::PassWatch::default()))
	}
}

/// Test-only: holds armed for a store that is not open yet, by its data directory. A pass that
/// runs during a start cannot be armed through the store's own watches in time.
#[cfg(test)]
static ARMED_AT_OPEN: std::sync::Mutex<Vec<(std::path::PathBuf, Pass, super::BasePagePause)>> =
	std::sync::Mutex::new(Vec::new());

#[cfg(test)]
impl PassWatches {
	pub(crate) fn of(&self, pass: Pass) -> &super::PassWatch {
		&self.0[Pass::ALL.iter().position(|each| *each == pass).unwrap()]
	}

	/// Arms one hold of `pass` for the store that opens next at `data_dir`. As
	/// [`super::PassWatch::arm`]: the receiver tells that the pass reached its first row, the
	/// sender releases it.
	pub(crate) fn arm_at_open(
		data_dir: &std::path::Path,
		pass: Pass,
	) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
		let (reached, arrived) = std::sync::mpsc::channel();
		let (release, resume) = std::sync::mpsc::channel();
		ARMED_AT_OPEN.lock().unwrap().push((
			data_dir.to_path_buf(),
			pass,
			super::BasePagePause {
				reached,
				release: resume,
			},
		));
		(arrived, release)
	}

	/// Takes the holds armed for `data_dir` into these watches. The maintenance owner calls it
	/// before its first pass.
	pub(crate) fn adopt(&self, data_dir: &std::path::Path) {
		let mut armed = ARMED_AT_OPEN.lock().unwrap();
		let mut at = 0;
		while at < armed.len() {
			if armed[at].0 == data_dir {
				let (_, pass, hold) = armed.remove(at);
				*self.of(pass).hold.lock().unwrap() = Some(hold);
			} else {
				at += 1;
			}
		}
	}
}

/// The stop a pass looks at: the maintenance stop, and for the overlap worker its cancel too.
#[derive(Clone)]
pub(crate) struct PassStop {
	stop: Option<Receiver<bool>>,
	cancel: Option<Receiver<bool>>,
	#[cfg(test)]
	watches: Option<std::sync::Arc<PassWatches>>,
}

impl PassStop {
	/// The decision maintenance stop.
	pub(crate) fn of(stop: &Receiver<bool>) -> Self {
		Self {
			stop: Some(stop.clone()),
			cancel: None,
			#[cfg(test)]
			watches: None,
		}
	}

	/// For a caller that nothing stops. Every use is named in the architecture census.
	pub(crate) fn never() -> Self {
		Self {
			stop: None,
			cancel: None,
			#[cfg(test)]
			watches: None,
		}
	}

	/// This stop, or the overlap worker's cancel, whichever is seen first.
	pub(crate) fn or_cancelled(mut self, cancel: &Receiver<bool>) -> Self {
		self.cancel = Some(cancel.clone());
		self
	}

	#[cfg(test)]
	pub(crate) fn watched(mut self, watches: &std::sync::Arc<PassWatches>) -> Self {
		self.watches = Some(watches.clone());
		self
	}

	pub(crate) fn seen(&self) -> bool {
		self.stop.as_ref().is_some_and(|stop| *stop.borrow())
			|| self.cancel.as_ref().is_some_and(|cancel| *cancel.borrow())
	}

	/// `Err` once the stop is seen: the look a pass takes between two of its parts.
	pub(crate) fn check(&self) -> Result<(), Stopped> {
		if self.seen() { Err(Stopped) } else { Ok(()) }
	}

	/// The rows of a pass whose row is only computed (decoded, hashed, compared, moved): the stop
	/// is looked at before the first row and then after every [`STOP_CHECK_ROWS`] rows.
	pub(crate) fn computed<I: IntoIterator>(
		&self,
		pass: Pass,
		rows: I,
	) -> PassRows<'_, I::IntoIter> {
		self.rows(pass, rows, STOP_CHECK_ROWS)
	}

	/// The rows of a pass whose row awaits a read: the stop is looked at before every row.
	pub(crate) fn awaited<I: IntoIterator>(
		&self,
		pass: Pass,
		rows: I,
	) -> PassRows<'_, I::IntoIter> {
		self.rows(pass, rows, 1)
	}

	fn rows<I: IntoIterator>(
		&self,
		pass: Pass,
		rows: I,
		every: usize,
	) -> PassRows<'_, I::IntoIter> {
		#[cfg(not(test))]
		let _ = pass;
		PassRows {
			stop: self,
			rows: rows.into_iter(),
			every,
			until_look: 0,
			ended: false,
			#[cfg(test)]
			pass,
		}
	}
}

/// The rows of one pass. See [`PassStop::computed`].
pub(crate) struct PassRows<'a, I> {
	stop: &'a PassStop,
	rows: I,
	every: usize,
	until_look: usize,
	ended: bool,
	#[cfg(test)]
	pass: Pass,
}

impl<I: Iterator> Iterator for PassRows<'_, I> {
	type Item = Result<I::Item, Stopped>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.ended {
			return None;
		}
		if self.until_look == 0 {
			if self.stop.seen() {
				self.ended = true;
				return Some(Err(Stopped));
			}
			self.until_look = self.every;
		}
		self.until_look -= 1;
		let row = self.rows.next()?;
		#[cfg(test)]
		if let Some(watches) = &self.stop.watches {
			watches.of(self.pass).visit();
		}
		Some(Ok(row))
	}
}

#[cfg(test)]
mod tests;
