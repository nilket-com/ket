use std::fs::File;
use std::io;

#[cfg(not(test))]
pub(super) fn open() -> io::Result<File> {
	File::open("/proc/locks")
}

#[cfg(test)]
pub(super) type Source = Box<dyn FnMut() -> io::Result<Box<dyn io::Read>>>;

#[cfg(test)]
thread_local! {
	pub(super) static SOURCE: std::cell::RefCell<Option<Source>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn open() -> io::Result<Box<dyn io::Read>> {
	SOURCE.with(|source| match &mut *source.borrow_mut() {
		Some(open) => open(),
		None => Ok(Box::new(File::open("/proc/locks")?) as Box<dyn io::Read>),
	})
}
