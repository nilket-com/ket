# Sealed stop: the gate inputs of a serial pair that stopped on isolation alone

The default arm of a serial cache pair on a measured host, 2026-12-01. The arm completed and
nine of the gate's ten conditions passed. `isolation` failed because a read-only status viewer
was started on the host during the arm's last minute, so the treatment arm was never admitted.

These are the gate's inputs, reduced to what the gate reads. They are a control for the gate's
rules, not evidence of anything about the database.

Each file is its origin in the run's sealed result with one replacement: the measured host's
log root is written as `/measured-host/logs`. Nothing else differs. The digests below are of
the origins, before that replacement.

| File here | Origin | sha256 of the origin |
|---|---|---|
| `gate.json` | the recorded gate | `6d8473000b9a434cb19ac7f819a238f51dc3d24c76413a88de42f481df2d9a76` |
| `summary.json` | the arm's summary, regenerated from the sealed block by the run's pinned decide tool (`d198a3af…`) | `633af763e1b5e982f5f35d00e5de31e44a6e3486daa2d0649ff33d86bdbea334` |
| `isolation.json` | the interference read, reduced to `result`, `adequate`, `label`, `reader_sha256`, `reasons` | `2f670d878c8ab5f1d793f7359f42c973b42ee0cc3189d240956d4177af41da47` |
| `cleanup.json` | the cleanup census | `2fe1621d55c5ba85e273ed6936bb08721b94cae748da9d76fa125a82ab71d194` |
| `barrier/admitted.json` | the arm's admission | `17652bba3bdb57c8a360f7e66ef869521c9c88f722995d110cedf78e1ed0e9d9` |
| `barrier/release` | the barrier's release | `04d95304e50a6c9762ecb15cd4b4832e19e0392737d8714d684598740e860eca` |
| `barrier/20261201snw-bigfoot-pd.started` | the barrier's start marker | `c263e0d90af23a054bf3475889f7353b171b2c68addbd81a5e2f5c3dbc6d7cf7` |
| `arm.exit` | the launcher's exit record of the arm | `19eaf43821a7660ec323a87c8457bf74823beb296c39f5e01aa8a683aa50f061` |
| `expected-pair.json` | the `pair_barrier` field of the block's record of its barrier | derived |
| `replay.json` | names the files above for the replay; written for this directory | none |

The run's own seal over its launch directory is `2b4ed2dabe4437a162ba08343c5b763155edfcd21b091a0f4525728bc0a93586`.
No configuration file of the run is here or was read to make this.

With the sealed result at hand, `tests/replay_sealed_stop.rs` compares every file here with
its origin under that one replacement (`NILKET_EXPERIMENT_SEALED_STOP_ORIGIN` and
`NILKET_EXPERIMENT_SEALED_STOP_HOST_ROOT`). Without it, the lane checks that no file here
names a host path and that the gate replays these inputs to the recorded stop.
