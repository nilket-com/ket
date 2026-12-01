//! `nilket-experiment`: the diagnostic A/B runner.
//!
//! One invocation runs a serial pair: the default arm, a stop-before-treatment gate on its
//! sealed outputs, the treatment arm only on a reproduced GO, the paired decision, and a seal
//! over everything written. What varies between experiments (pins, labels, identities,
//! thresholds) is the profile; what is tested is this code.
//!
//! This cut runs stub arms and replays the gate over sealed evidence of earlier runs. Real
//! arms (the delegated cgroup v2 interface, the interference reader, the arm summary) are not
//! here yet, and a profile cannot ask for them.
//!
//! Diagnostic only: nothing here is the frozen Section 8 campaign path.

pub mod cgroup;
pub mod decide;
pub mod digest;
pub mod evaluation;
pub mod evidence;
pub mod exact;
pub mod gate;
pub mod helper;
pub mod hostarm;
pub mod interference;
pub mod json;
pub mod latency;
pub mod pair;
pub mod procfs;
pub mod profile;
pub mod replay;
pub mod sampler;
pub mod status;
pub mod stub;
pub mod summarize;
pub mod testdir;
