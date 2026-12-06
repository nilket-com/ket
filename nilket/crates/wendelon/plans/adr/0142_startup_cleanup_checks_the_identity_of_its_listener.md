# ADR 0142: startup cleanup checks the identity of its listener

The PD25 startup ownership matrix faults a real bootstrap, waits for tracked cleanup, and verifies that a subsequent bootstrap can serve. Product CI on bfc143bde560 reached the io_workers panic and then connected to the former listener address. The receipt did not identify the accepting socket. The ephemeral address can already belong to a replacement.

On Linux the test hook borrows the bound TCP listener and reads its socket inode from its procfs fd link. It retains its address and identity as data. After cleanup completes, Error, Panic and Cancel cases check for that identity across the current process's fd links. A link that vanishes during inspection can be skipped. Other inspection errors yield incomplete evidence and fail the test. A parked Cancel case supplies a live positive before abort. Supported non-Linux builds keep the existing address probe.

The parent control binds a distinct replacement after the io_workers panic, proves it is listening at the recorded address and verifies that the original inode is absent. With the replacement held alive, the original address assertion must fail. A failed bind or missing premise earns no credit. On the corrected implementation the same control must pass. An injected observation failure exercises the same path used for the release assertion.

All other tracked cleanup, task, ownership, reboot, durable index and formation checks keep their existing semantics. The witness concerns this process. The original CI socket owner remains unknown. Qualification calls for exact RED/GREEN controls and five unloaded then five loaded matrix rounds before stack Product CI.
