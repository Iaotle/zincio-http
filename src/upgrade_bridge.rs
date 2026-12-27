//! The write half shared by HTTP/2 and HTTP/3 upgraded streams.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::AsyncWrite;

/// Writer side of the bridge between an upgraded stream and the task
/// that drives the protocol stream.
pub(crate) struct UpgradedSendStreamBridge {
    // Borrows `tx`, so it is declared (and dropped) first.
    #[allow(clippy::type_complexity)]
    tx_fut: Option<Pin<Box<kanal::SendFuture<'static, Box<[u8]>>>>>,
    // In an `Arc`, so the borrow holds when the bridge moves. `None` after shutdown.
    tx: Option<Arc<kanal::AsyncSender<Box<[u8]>>>>,
    error_rx: oneshot::AsyncReceiver<std::io::Error>,
}

impl UpgradedSendStreamBridge {
    /// Creates the writer, the bytes receiver the protocol task drains,
    /// and the sender it reports its final error through.
    #[inline]
    pub(crate) fn channel() -> (
        Self,
        kanal::AsyncReceiver<Box<[u8]>>,
        oneshot::Sender<std::io::Error>,
    ) {
        let (tx, rx) = kanal::bounded_async(1);
        let (error_tx, error_rx) = oneshot::async_channel();
        (
            Self {
                tx_fut: None,
                tx: Some(Arc::new(tx)),
                error_rx,
            },
            rx,
            error_tx,
        )
    }
}

impl AsyncWrite for UpgradedSendStreamBridge {
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        let this = self.get_mut();

        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        let n = buf.len();
        let Some(tx) = this.tx.as_ref() else {
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        };

        loop {
            match tx.try_send(buf.into()) {
                Ok(true) => return Poll::Ready(Ok(n)),
                Ok(false) => {}
                Err(_) => return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into())),
            }

            // Since `kanal` doesn't expose method to wait until capacity is released,
            // let's just send a 0-byte message instead (HTTP/2 and HTTP/3 upgrade impls
            // would just filter them away).
            let boxed_buf = Box::new([]);
            let send_fut = tx.send(boxed_buf);
            // SAFETY: the future borrows the sender inside the `Arc`, which keeps its
            // address when the bridge moves and is dropped after `tx_fut`.
            let send_fut = unsafe {
                std::mem::transmute::<
                    kanal::SendFuture<'_, Box<[u8]>>,
                    kanal::SendFuture<'static, Box<[u8]>>,
                >(send_fut)
            };
            let mut send_fut = Box::pin(send_fut);

            match Pin::new(&mut send_fut).poll(cx) {
                Poll::Ready(Ok(_)) => {
                    // Try sending real data again in the next iteration.
                }
                Poll::Pending => {
                    // tx_fut has to be stored for the waker to get triggered in kanal.
                    // Data may be put on internal waitlist, but it's 0-byte anyway.
                    this.tx_fut = Some(send_fut);
                    break;
                }
                _ => {
                    break;
                }
            }
        }

        match Pin::new(&mut this.error_rx).poll(cx) {
            Poll::Ready(Ok(reason)) => Poll::Ready(Err(std::io::Error::other(reason))),
            Poll::Ready(Err(_task_dropped)) => {
                Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), std::io::Error>> {
        Poll::Ready(Ok(()))
    }

    #[inline]
    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        let this = self.get_mut();
        // Dropped, not closed: kanal's `close` discards what is still queued.
        this.tx_fut = None;
        this.tx = None;
        match Pin::new(&mut this.error_rx).poll(cx) {
            Poll::Ready(Ok(reason)) => Poll::Ready(Err(std::io::Error::other(reason))),
            Poll::Ready(Err(_task_dropped)) => Poll::Ready(Ok(())),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pending_write_survives_moving_the_bridge() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let (bridge, rx, _error_tx) = UpgradedSendStreamBridge::channel();
        let mut bridge = Box::new(bridge);
        // The channel holds one message: the first write fits, the second waits.
        assert!(Pin::new(&mut *bridge)
            .poll_write(&mut cx, b"one")
            .is_ready());
        assert!(Pin::new(&mut *bridge)
            .poll_write(&mut cx, b"two")
            .is_pending());

        let moved = *bridge;
        let mut bridge = Box::new(moved);
        let rx = rx.to_sync();
        assert_eq!(&*rx.recv().unwrap(), b"one");
        assert!(rx.recv().unwrap().is_empty());
        assert!(Pin::new(&mut *bridge)
            .poll_write(&mut cx, b"two")
            .is_ready());
    }

    #[test]
    fn shutdown_keeps_the_last_write() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let (mut bridge, rx, _error_tx) = UpgradedSendStreamBridge::channel();
        assert!(Pin::new(&mut bridge)
            .poll_write(&mut cx, b"last")
            .is_ready());
        assert!(Pin::new(&mut bridge).poll_shutdown(&mut cx).is_pending());

        let rx = rx.to_sync();
        assert_eq!(rx.recv().as_deref(), Ok(&b"last"[..]));
        assert!(rx.recv().is_err());
    }
}
