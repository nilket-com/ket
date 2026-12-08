use super::super::*;

struct ResetSource;

impl Drop for ResetSource {
	fn drop(&mut self) {
		lock_reader::SOURCE.with(|slot| slot.replace(None));
	}
}

// A proc refill resumes by record ordinal. Removing row zero after emitting
// it moves the held target from ordinal one to zero, behind the cursor.
struct Refill {
	rows: Vec<String>,
	next: usize,
	pending: io::Cursor<Vec<u8>>,
}

impl Read for Refill {
	fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
		let copied = self.pending.read(buf)?;
		if copied != 0 || buf.is_empty() {
			return Ok(copied);
		}
		if self.next == 1 && self.rows.len() == 2 {
			self.rows.remove(0);
		}
		let Some(row) = self.rows.get(self.next) else {
			return Ok(0);
		};
		self.next += 1;
		self.pending = io::Cursor::new(row.as_bytes().to_vec());
		self.pending.read(buf)
	}
}

#[test]
fn replacement_attempt_recovers_a_granted_row_skipped_at_refill() {
	for asynchronous in [false, true] {
		let fixture = Arc::new(Mutex::new(IdentityFixture::new("lock-evidence-refill")));
		let initial = fixture.lock().unwrap().identity.clone();
		let root = fixture.lock().unwrap().paths.root.clone();
		let calls = AtomicUsize::new(0);
		let _reset = ResetSource;
		let probe = |_| {
			let call = calls.fetch_add(1, Ordering::SeqCst);
			if call == 0 {
				let mut fixture = fixture.lock().unwrap();
				fixture.replace_session();
				let m = fs::metadata(&fixture.paths.lock).unwrap();
				let row = format!(
					"2: FLOCK ADVISORY WRITE {} {:x}:{:x}:{} 0 EOF\n",
					fixture.identity.owner_pid,
					libc::major(m.dev()),
					libc::minor(m.dev()),
					m.ino()
				);
				let mut opens = 0;
				lock_reader::SOURCE.with(|slot| {
					slot.replace(Some(Box::new(move || {
						opens += 1;
						if opens == 2 {
							return Ok(Box::new(Refill {
								rows: vec![
									"1: FLOCK ADVISORY WRITE 1 0:0:0 0 EOF\n".into(),
									row.clone(),
								],
								next: 0,
								pending: io::Cursor::default(),
							}));
						}
						Ok(Box::new(io::Cursor::new(row.clone())))
					})))
				});
			}
			Ok(())
		};
		let state = if asynchronous {
			let runtime = tokio::runtime::Builder::new_current_thread()
				.enable_all()
				.build()
				.unwrap();
			runtime.block_on(discover_async_root_with(root, false, &|ep| {
				Box::pin(std::future::ready(probe(ep))) as AsyncHealthFuture<'_>
			}))
		} else {
			discover_blocking_root_with(root, false, &probe)
		};
		let expected = fixture.lock().unwrap().identity.clone();
		assert_stability_result(
			StabilityCase::FalseReady,
			state,
			&initial,
			&expected,
			calls.load(Ordering::SeqCst),
		);
	}
}

#[test]
fn exhausted_scans_for_live_owner_are_unverifiable() {
	let fixture = IdentityFixture::new("lock-evidence-no-row");
	let opens = Arc::new(AtomicUsize::new(0));
	let count = opens.clone();
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|s| {
		s.replace(Some(Box::new(move || {
			count.fetch_add(1, Ordering::SeqCst);
			Ok(Box::new(io::empty()))
		})))
	});
	assert!(matches!(
		observe_identity(&fixture.paths.root),
		IdentityObservation::Settled(LocalWorkspace::Unverifiable {
			evidence: Evidence::OwnershipLock,
			..
		})
	));
	assert_eq!(opens.load(Ordering::SeqCst), 2);
}

#[test]
fn a_waiter_is_skipped_and_a_later_foreign_grant_survives_short_reads() {
	let waiter = "1: -> FLOCK ADVISORY WRITE 11 00:00:42 0 EOF\n";
	let grant = "2: FLOCK ADVISORY WRITE 22 00:00:42 0 EOF\n";
	assert_eq!(
		scan_lock_rows(io::Cursor::new(waiter), (0, 42)).unwrap(),
		None
	);
	let reader = BufReader::with_capacity(3, io::Cursor::new(format!("{waiter}{grant}")));
	assert_eq!(scan_lock_rows(reader, (0, 42)).unwrap(), Some(22));
}

#[test]
fn replacing_lock_path_during_second_scan_invalidates_the_grant() {
	let fixture = IdentityFixture::new("lock-evidence-path-change");
	let path = fixture.paths.lock.clone();
	let m = fs::metadata(&path).unwrap();
	let row = format!(
		"1: FLOCK ADVISORY WRITE {} {:x}:{:x}:{} 0 EOF\n",
		fixture.identity.owner_pid,
		libc::major(m.dev()),
		libc::minor(m.dev()),
		m.ino()
	);
	let mut opens = 0;
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|s| {
		s.replace(Some(Box::new(move || {
			opens += 1;
			if opens == 1 {
				return Ok(Box::new(io::empty()));
			}
			fs::rename(&path, path.with_extension("old"))?;
			File::create(&path)?;
			Ok(Box::new(io::Cursor::new(row.clone())))
		})))
	});
	assert_eq!(
		observe_identity(&fixture.paths.root),
		IdentityObservation::Changed
	);
}

#[test]
fn process_start_token_requires_complete_numeric_evidence() {
	let original = fs::read("/proc/self/stat").unwrap();
	let pid = std::process::id();
	assert!(parse_stat_token(&original, pid).is_ok());
	assert!(parse_stat_token(&original[..original.len() - 1], pid).is_err());
	assert!(parse_stat_token(&[b'x'; 4096], pid).is_err());
	let bad = format!("{pid} (with ) inside) S {}invalid\n", "0 ".repeat(18));
	assert!(parse_stat_token(bad.as_bytes(), pid).is_err());
}

#[test]
fn no_granted_row_still_distinguishes_owner_gone_and_pid_reuse() {
	let mut fixture = IdentityFixture::new("lock-evidence-no-row-token");
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|slot| slot.replace(Some(Box::new(|| Ok(Box::new(io::empty()))))));
	write_runtime(
		&fixture.paths,
		&fixture.marker,
		fixture.identity.owner_pid,
		"0".into(),
		Uuid::new_v4(),
	);
	assert!(matches!(
		observe_identity(&fixture.paths.root),
		IdentityObservation::Settled(LocalWorkspace::Stale {
			cause: StaleCause::PidRecycled,
			..
		})
	));
	fixture.holder.take().unwrap().release();
	assert!(matches!(
		observe_identity(&fixture.paths.root),
		IdentityObservation::Settled(LocalWorkspace::Stale {
			cause: StaleCause::OwnerGone,
			..
		})
	));
}

#[test]
fn scan_read_error_is_ownership_uncertainty() {
	let fixture = IdentityFixture::new("lock-evidence-scan-error");
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|slot| {
		slot.replace(Some(Box::new(|| {
			Err(io::ErrorKind::PermissionDenied.into())
		})))
	});
	assert!(matches!(
		observe_identity(&fixture.paths.root),
		IdentityObservation::Settled(LocalWorkspace::Unverifiable {
			evidence: Evidence::OwnershipLock,
			..
		})
	));
}

#[test]
fn marker_without_runtime_is_absent_after_two_empty_lock_scans() {
	let root = fresh_root("lock-evidence-stopped");
	let paths = ProfilePaths::new(root.clone());
	write_marker(&paths, FORMAT_VERSION);
	File::create(&paths.lock).unwrap();
	assert!(!paths.runtime.exists());

	let opens = Arc::new(AtomicUsize::new(0));
	let count = Arc::clone(&opens);
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|slot| {
		slot.replace(Some(Box::new(move || {
			count.fetch_add(1, Ordering::SeqCst);
			Ok(Box::new(io::empty()))
		})))
	});

	assert!(matches!(
		blocking_discover(Some(&root)),
		LocalWorkspace::Absent { profile_root } if profile_root == root
	));
	assert_eq!(opens.load(Ordering::SeqCst), 2);
	fs::remove_dir_all(root).unwrap();
}

#[test]
fn process_read_failures_distinguish_gone_from_unverifiable() {
	let fixture = IdentityFixture::new("lock-evidence-process-read");
	let observe = |errno| {
		observe_identity_with_token(&fixture.paths.root, &|| {}, &|pid| {
			assert_eq!(pid, fixture.identity.owner_pid);
			Err(process_read_error(io::Error::from_raw_os_error(errno)))
		})
	};
	assert!(matches!(
		observe(libc::ESRCH),
		IdentityObservation::Settled(LocalWorkspace::Stale {
			cause: StaleCause::OwnerGone,
			..
		})
	));
	assert!(matches!(
		observe(libc::EACCES),
		IdentityObservation::Settled(LocalWorkspace::Unverifiable {
			evidence: Evidence::OwnerProcess,
			..
		})
	));
}

#[test]
fn granted_row_without_runtime_reports_starting() {
	let root = fresh_root("lock-evidence-starting");
	let paths = ProfilePaths::new(root.clone());
	write_marker(&paths, FORMAT_VERSION);
	let m = File::create(&paths.lock).unwrap().metadata().unwrap();
	let row = format!(
		"1: FLOCK ADVISORY WRITE 22 {:x}:{:x}:{} 0 EOF\n",
		libc::major(m.dev()),
		libc::minor(m.dev()),
		m.ino()
	);
	let _reset = ResetSource;
	lock_reader::SOURCE.with(|slot| {
		slot.replace(Some(Box::new(move || {
			Ok(Box::new(io::Cursor::new(row.clone())))
		})))
	});
	assert!(
		matches!(blocking_discover(Some(&root)), LocalWorkspace::Starting { owner_pid: 22, profile_root } if profile_root == root)
	);
	fs::remove_dir_all(root).unwrap();
}
