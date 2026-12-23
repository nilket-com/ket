# State work deferred from ADR 0170

These individual follow-up entries close the scope of ADR 0170 draft2 on main 06774502. They register variable-size work for separate investigation and source review. They establish neither an observed production stall nor an instruction to implement a fix. Closed-work and snapshot-clone costs are included in ADR 0170's release table as context only. No entry below blocks its GREEN source work.

| Item | Main location | Classification and separate remaining work |
|---|---|---|
| Closed certification inventory | network/data_server/certification.rs closed_work 1281–1366 | Parent/child-size work under the state read guard; measure and investigate coherent projection separately |
| State snapshot cloning | consensus/raft_storage.rs state_snapshot 5584 | Full state-size clone under the read guard; helper use after release cannot remove its guard cost |
| Reader preparation | network/data_server/reader.rs 1128, 1431, 1484 onward | Catalog/snapshot and winner/proof-size work on a different request path; audit its awaits and CPU spans separately |
| Cleanup selection and rewrite | network/data_server/cleanup.rs 205, 258, 463, 566 | Debt/slab-size selection, evidence and delegated rewrite; determine actual execution thread before proposing changes |
| Descriptor migration | network/data_server/descriptor_migration.rs 116 | Snapshot/migration-size preparation outside certification; separate timing and coherence review |
| Replication migration inventory | network/data_server/write_replication.rs 619, 1631 | Snapshot and migration-list copying; separate cost and lifecycle review |
| Tenant policy refresh | network/data_server/tenant_policy.rs 46 | State snapshot and tenant-map reconstruction; preserve cache applied-index coherence in any separate change |
| Observation | network/data_server/observation.rs 134 | Snapshot/capture work outside certification; classify snapshot and post-read costs separately |
| Streaming admission | network/data_server/streaming.rs 128 | Snapshot and schema/retention selection on CDC path; separate audit |
| Control server | network/control_server.rs 1068 onward | Multiple snapshot callers and state-sized control inventories; separate per-operation audit |
| Sweeper | storage/sweeper.rs 1222, 1686, 1706, 2275 onward | Existing DC-158 tier-stat work already uses the helper; other snapshot/inventory work requires separate classification |
| Data-server entry points | network/data_server.rs 1171, 2426 | Snapshot callers in the parent module; separate state-size and continuation review |
