//! Receive windows a server decides while the connection runs.

use std::{any::Any, sync::Arc};

/// What there is of an HTTP/2 connection's request data.
#[derive(Clone, Copy, Debug)]
pub struct ReceiveState {
    /// Bytes that wait for a handler to take them.
    pub waiting: usize,
    /// Bytes the client may still send.
    pub open: usize,
    /// Bytes handlers have taken or let go of since the last call.
    pub taken: usize,
    /// The client goes by the stream window it was last given.
    pub settled: bool,
}

/// The windows a connection is to have.
#[derive(Clone, Copy, Debug)]
pub struct ReceiveWindows {
    /// What the client may send on the connection from now on, besides what waits.
    /// Credit it already has is not taken back.
    pub connection: usize,
    /// What of each stream may be on its way or wait. A smaller one holds for the
    /// streams that are open too.
    pub stream: u32,
}

/// Decides the receive windows of an HTTP/2 connection.
pub trait ReceivePolicy {
    /// Called when a request with a body begins and when its data comes or is taken.
    fn windows(&mut self, now: ReceiveState) -> ReceiveWindows;

    /// Dropped once nothing waits any more, which can be after the connection's end.
    fn guard(&self) -> Arc<dyn Any + Send + Sync>;
}
