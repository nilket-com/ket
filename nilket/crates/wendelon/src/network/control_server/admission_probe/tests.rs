//! Test-only reads of a control server's applied state and visible epoch, for
//! controls whose node is still inside startup (held at a checkpoint or waiting
//! on its JOIN), where no `WendelonNode` exists to read them from.

use super::*;
use crate::consensus::raft_storage::SmState;

/// The state machine's applied state, as the control server reads it.
pub(crate) async fn applied_state(control: &WendelonControlServer) -> SmState {
	control.state_machine.state_snapshot().await
}

/// The epoch the control server currently holds visible.
pub(crate) fn visible_epoch(control: &WendelonControlServer) -> MembershipEpoch {
	control.epoch_rx.borrow().as_ref().clone()
}
