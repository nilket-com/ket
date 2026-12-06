# ADR 0746: persisted TPC-H preparation publishes complete files

## Context

Two strict SF1 probes share a dataset directory. The Product CI run on bfc143bde560 failed while verifying customer.parquet. A concurrent preparer can truncate the file between another preparer's write and its verification. The historical error was "Required field type_ is missing". A controlled partial-file error at the same verification site establishes the hazard. Its text must be recorded separately.

## Decision

A preparer creates the dataset directory if needed, opens it, takes an exclusive file lock, and rechecks the manifest while holding the lock. A loader opens the existing directory read-only and takes a shared lock through manifest parsing and table validation. Participants keep the directory inode stable. This protocol coordinates processes and threads using the updated implementation. Existing datasets require no new files to load. FullHash and ManifestOnly retain their existing meanings.

Before regeneration the writer removes the invalid manifest. It writes all eight tables to private same-filesystem staging paths, syncs each file, verifies unique keys and hashes there, and records final paths in the manifest. It renames complete tables into place, syncs the staged manifest, renames it last, and syncs the dataset directory. Ordinary failure cleans up attempt-owned staging files. A failure during table publication may leave whole uncommitted tables. A subsequent prepare regenerates them. A directory sync error after publication reports visible publication with uncertain durability through the existing string error API.

Validation is coherent during a locked call. A path opened later refers to an individual file and does not pin the generation. An interrupted series of renames can leave complete files from different generations. Intermediate renames carry no power-loss ordering promise. The manifest format, signatures, schemas and fingerprints stay compatible.

## Controls and evidence

On the parent, pause B after writing customer, pause A after truncation and release B to verify. Record the parser error and site. Repeat with a child-process participant. On the implementation, witness actual lock contention before releasing the owner and verify reuse without rewriting. Exercise stale-manifest recovery, failure before and during table publication, reader/writer contention, error after manifest publication, and read-only access to a legacy dataset. Each series start uses a fresh run-owned root. The accepted proposal records the unloaded and loaded series and the separate stack Product CI gate.
