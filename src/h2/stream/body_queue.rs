//! Request body frames on their way from the connection to the handler.
//!
//! The connection never waits for the handler: what the handler has not taken stays
//! here, and the peer gets its flow-control credit back (RFC 9113 Section 6.9) only
//! once it is taken or thrown away. So the windows bound the queue.

use std::{
    any::Any,
    collections::VecDeque,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;

use super::BodyMsg;

/// More than this waits only in buffers of its own, not in the shared read buffer.
const BACKLOG: usize = 64 << 10;
/// Shorter frames are put together when they have to wait.
const SHORT: usize = 4 << 10;

/// The request body bytes handlers have let go of since the connection last looked.
pub(crate) struct Released {
    state: Mutex<ReleasedState>,
    /// Wakes the connection when it has credit worth a WINDOW_UPDATE to give back.
    wake_tx: kanal::AsyncSender<()>,
    /// Held for as long as anything waits (`ReceivePolicy::guard`). With it, what a handler
    /// has taken still counts until it is dropped.
    guard: Option<Arc<dyn Any + Send + Sync>>,
}

#[derive(Default)]
struct ReleasedState {
    connection_step: usize,
    stream_step: usize,
    total: usize,
    streams: FxHashMap<u32, usize>,
}

impl Released {
    #[inline]
    pub(crate) fn new(
        wake_tx: kanal::AsyncSender<()>,
        connection_step: usize,
        stream_step: usize,
        guard: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Arc<Self> {
        Arc::new(Released {
            state: Mutex::new(ReleasedState {
                connection_step,
                stream_step,
                ..Default::default()
            }),
            wake_tx,
            guard,
        })
    }

    #[inline]
    pub(crate) fn set_steps(&self, connection_step: usize, stream_step: usize) {
        let mut state = self.state.lock();
        state.connection_step = connection_step;
        state.stream_step = stream_step;
    }

    #[inline]
    fn add(&self, stream_id: u32, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let wake = {
            let mut state = self.state.lock();
            state.total += bytes;
            let stream = state.streams.entry(stream_id).or_default();
            *stream += bytes;
            *stream >= state.stream_step || state.total >= state.connection_step
        };
        if wake {
            let _ = self.wake_tx.try_send(());
        }
    }

    /// Moves what was let go of into `streams`, by stream, and returns the total.
    #[inline]
    pub(crate) fn take(&self, streams: &mut Vec<(u32, usize)>) -> usize {
        let mut state = self.state.lock();
        streams.extend(state.streams.drain());
        std::mem::take(&mut state.total)
    }
}

/// Data a handler has taken and not dropped.
struct Taken {
    data: Bytes,
    released: Arc<Released>,
    stream_id: u32,
}

impl AsRef<[u8]> for Taken {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Taken {
    #[inline]
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        let bytes = data.len();
        drop(data);
        self.released.add(self.stream_id, bytes);
    }
}

enum Waiting {
    Message(BodyMsg),
    Gathered(BytesMut),
}

struct State {
    messages: VecDeque<Waiting>,
    /// Bytes of DATA in `messages`.
    bytes: usize,
    reader: Option<Waker>,
    sender_gone: bool,
    receiver_gone: bool,
}

struct Queue {
    state: Mutex<State>,
    released: Arc<Released>,
    stream_id: u32,
}

impl Queue {
    /// Throws away the DATA nobody will read, for the peer to have its credit back.
    fn discard(&self) {
        let (messages, bytes) = {
            let mut state = self.state.lock();
            let messages = std::mem::take(&mut state.messages);
            (messages, std::mem::take(&mut state.bytes))
        };
        drop(messages);
        self.released.add(self.stream_id, bytes);
    }
}

/// The connection's end.
pub(crate) struct BodySender(Arc<Queue>);

/// The handler's end.
pub(crate) struct BodyReceiver(Arc<Queue>);

#[inline]
pub(crate) fn body_queue(stream_id: u32, released: Arc<Released>) -> (BodySender, BodyReceiver) {
    let queue = Arc::new(Queue {
        state: Mutex::new(State {
            messages: VecDeque::new(),
            bytes: 0,
            reader: None,
            sender_gone: false,
            receiver_gone: false,
        }),
        released,
        stream_id,
    });
    (BodySender(Arc::clone(&queue)), BodyReceiver(queue))
}

impl BodySender {
    /// Hands `msg` to the handler. Gives back how many bytes of DATA wait for it now,
    /// or `None`, and the message is dropped, when it let the body go.
    #[inline]
    pub(crate) fn send(&self, msg: BodyMsg) -> Option<usize> {
        let (reader, bytes) = {
            let mut state = self.0.state.lock();
            if state.receiver_gone {
                return None;
            }
            let state = &mut *state;
            match msg {
                BodyMsg::Data(data) => {
                    state.bytes += data.len();
                    let alone = state.messages.is_empty();
                    if state.bytes > BACKLOG || (data.len() < SHORT && !alone) {
                        gather(&mut state.messages, &data);
                    } else {
                        state
                            .messages
                            .push_back(Waiting::Message(BodyMsg::Data(data)));
                    }
                }
                msg => state.messages.push_back(Waiting::Message(msg)),
            }
            (state.reader.take(), state.bytes)
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        Some(bytes)
    }
}

#[inline]
fn gather(messages: &mut VecDeque<Waiting>, data: &Bytes) {
    if let Some(Waiting::Gathered(last)) = messages.back_mut() {
        if last.len() + data.len() <= BACKLOG {
            last.extend_from_slice(data);
            return;
        }
    }
    messages.push_back(Waiting::Gathered(BytesMut::from(&data[..])));
}

impl Drop for BodySender {
    #[inline]
    fn drop(&mut self) {
        let reader = {
            let mut state = self.0.state.lock();
            state.sender_gone = true;
            state.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

impl BodyReceiver {
    /// The next message, or `None` once the connection has dropped the stream.
    #[inline]
    pub(crate) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<BodyMsg>> {
        let (msg, bytes) = {
            let mut state = self.0.state.lock();
            let msg = match state.messages.pop_front() {
                Some(Waiting::Message(msg)) => msg,
                Some(Waiting::Gathered(data)) => BodyMsg::Data(data.freeze()),
                None if state.sender_gone => return Poll::Ready(None),
                None => {
                    if !state
                        .reader
                        .as_ref()
                        .is_some_and(|reader| reader.will_wake(cx.waker()))
                    {
                        state.reader = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
            };
            let bytes = match &msg {
                BodyMsg::Data(data) => data.len(),
                _ => 0,
            };
            state.bytes -= bytes;
            (msg, bytes)
        };
        let queue = &self.0;
        Poll::Ready(Some(match msg {
            BodyMsg::Data(data) if queue.released.guard.is_some() => {
                BodyMsg::Data(Bytes::from_owner(Taken {
                    data,
                    released: Arc::clone(&queue.released),
                    stream_id: queue.stream_id,
                }))
            }
            msg => {
                queue.released.add(queue.stream_id, bytes);
                msg
            }
        }))
    }
}

impl Drop for BodyReceiver {
    #[inline]
    fn drop(&mut self) {
        self.0.state.lock().receiver_gone = true;
        self.0.discard();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue() -> (
        Arc<Released>,
        kanal::AsyncReceiver<()>,
        BodySender,
        BodyReceiver,
    ) {
        let (wake_tx, wake_rx) = kanal::bounded_async(1);
        let released = Released::new(wake_tx, 100, 50, None);
        let (tx, rx) = body_queue(1, Arc::clone(&released));
        (released, wake_rx, tx, rx)
    }

    fn data(byte: u8, len: usize) -> BodyMsg {
        BodyMsg::Data(Bytes::from(vec![byte; len]))
    }

    fn next(rx: &mut BodyReceiver) -> Option<BodyMsg> {
        let mut cx = Context::from_waker(Waker::noop());
        match rx.poll_recv(&mut cx) {
            Poll::Ready(msg) => msg,
            Poll::Pending => panic!("nothing waits"),
        }
    }

    fn released_by(released: &Released) -> (usize, Vec<(u32, usize)>) {
        let mut streams = Vec::new();
        (released.take(&mut streams), streams)
    }

    #[test]
    fn with_a_guard_data_counts_until_it_is_dropped() {
        let (wake_tx, _wake_rx) = kanal::bounded_async(1);
        let released = Released::new(wake_tx, 100, 50, Some(Arc::new(())));
        let (tx, mut rx) = body_queue(1, Arc::clone(&released));
        tx.send(data(1, 30));
        let Some(BodyMsg::Data(taken)) = next(&mut rx) else {
            panic!("no data");
        };
        let part = taken.slice(10..20);
        drop((taken, rx));
        assert_eq!(released_by(&released), (0, vec![]));
        drop(part);
        assert_eq!(released_by(&released), (30, vec![(1, 30)]));
    }

    #[test]
    fn credit_comes_back_only_for_what_was_taken() {
        let (released, wake_rx, tx, mut rx) = queue();
        assert_eq!(tx.send(data(1, 30)), Some(30));
        assert_eq!(tx.send(data(2, 40)), Some(70));
        assert_eq!(released_by(&released), (0, vec![]));

        assert!(matches!(next(&mut rx), Some(BodyMsg::Data(d)) if d == vec![1; 30]));
        assert!(
            !matches!(wake_rx.try_recv(), Ok(Some(()))),
            "too little to say"
        );
        assert!(matches!(next(&mut rx), Some(BodyMsg::Data(d)) if d == vec![2; 40]));
        assert!(matches!(wake_rx.try_recv(), Ok(Some(()))));
        assert_eq!(released_by(&released), (70, vec![(1, 70)]));
    }

    #[test]
    fn credit_comes_back_for_what_nobody_will_take() {
        let (released, _wake_rx, tx, rx) = queue();
        tx.send(data(1, 30));
        drop(rx);
        assert_eq!(released_by(&released).0, 30);
        assert_eq!(tx.send(data(1, 5)), None);

        let (released, _wake_rx, tx, rx) = queue();
        tx.send(data(1, 30));
        drop(tx);
        assert_eq!(released_by(&released).0, 0);
        drop(rx);
        assert_eq!(released_by(&released).0, 30);
    }

    #[test]
    fn what_was_sent_before_the_end_is_still_there_after_it() {
        let (_released, _wake_rx, tx, mut rx) = queue();
        tx.send(data(1, 3));
        tx.send(BodyMsg::EndStream);
        drop(tx);
        assert!(matches!(next(&mut rx), Some(BodyMsg::Data(_))));
        assert!(matches!(next(&mut rx), Some(BodyMsg::EndStream)));
        assert!(next(&mut rx).is_none());
    }

    #[test]
    fn many_small_frames_wait_in_few_buffers_and_in_order() {
        let (released, _wake_rx, tx, mut rx) = queue();
        let sent: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        for byte in &sent {
            tx.send(BodyMsg::Data(Bytes::copy_from_slice(&[*byte])));
        }
        assert!(rx.0.state.lock().messages.len() < 8);
        let mut got = Vec::new();
        while got.len() < sent.len() {
            let Some(BodyMsg::Data(data)) = next(&mut rx) else {
                panic!("ended early");
            };
            got.extend_from_slice(&data);
        }
        assert!(got == sent);
        assert_eq!(released_by(&released).0, sent.len());
    }
}
