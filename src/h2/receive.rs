//! The connection receive window, decided by the server while the connection runs.

use std::{any::Any, sync::Arc};

/// What there is of an HTTP/2 connection's request data.
#[derive(Clone, Copy, Debug)]
pub struct ReceiveState {
    /// Bytes handlers have not taken, or have taken and not dropped when the policy has a guard.
    pub waiting: usize,
    /// Bytes the client may still send on the connection.
    pub open: usize,
    /// Bytes handlers have let go of since the last call.
    pub taken: usize,
}

/// Decides the connection receive window of an HTTP/2 connection.
pub trait ReceivePolicy {
    /// Returns what the client may send on the connection from now on, besides what waits.
    /// Called when a request with a body begins and when its data comes or is let go of.
    /// Credit the client already has is not taken back.
    fn connection_window(&mut self, now: ReceiveState) -> usize;

    /// A value kept until no request data of the connection is held any more, which can be
    /// after the connection's end. With one, data counts as waiting until it is dropped.
    fn guard(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        None
    }
}
