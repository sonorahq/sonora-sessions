//! What one connection has sent of a message that is not complete yet. The WebSocket keeps such a
//! part in memory until the rest arrives, so clients that never send the rest have to be counted
//! like those that never read.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use crate::hub::Hub;

/// Counts the bytes that arrived on a connection since its last message was dealt with.
#[derive(Clone)]
pub struct Inbox(Arc<Shared>);

struct Shared {
    /// `None` once the connection was given up. Nothing more is counted for it.
    bytes: Mutex<Option<usize>>,
    /// What waits for or from every connection of the server together, in bytes.
    total: Arc<AtomicUsize>,
}

impl Inbox {
    /// An inbox whose bytes count towards `total` as well.
    pub fn counted(total: Arc<AtomicUsize>) -> Self {
        Self(Arc::new(Shared {
            bytes: Mutex::new(Some(0)),
            total,
        }))
    }

    /// Notes that `bytes` more arrived.
    pub fn arrived(&self, bytes: usize) {
        if let Some(waiting) = &mut *self.bytes() {
            *waiting += bytes;
            self.0.total.fetch_add(bytes, Relaxed);
        }
    }

    /// Notes that nothing is kept of what arrived so far.
    pub fn clear(&self) {
        if let Some(waiting) = &mut *self.bytes() {
            self.0.total.fetch_sub(std::mem::take(waiting), Relaxed);
        }
    }

    /// How many bytes are kept now.
    pub fn size(&self) -> usize {
        self.bytes().unwrap_or(0)
    }

    /// Stops counting, since the connection was given up and frees what it holds.
    pub fn give_up(&self) {
        self.clear();
        *self.bytes() = None;
    }

    fn bytes(&self) -> MutexGuard<'_, Option<usize>> {
        self.0
            .bytes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        let bytes = self.bytes.get_mut();
        let bytes = bytes.unwrap_or_else(|poisoned| poisoned.into_inner());
        self.total.fetch_sub(bytes.unwrap_or(0), Relaxed);
    }
}

/// Where a connection finds its inbox, which it gets when it becomes a WebSocket. Until then the
/// limits of the HTTP server hold.
pub type Slot = Arc<OnceLock<Inbox>>;

/// A connection that counts what arrives on it. When too much waits on the whole server it has the
/// hub make room.
pub struct Counted {
    stream: TcpStream,
    slot: Slot,
    hub: Arc<Hub>,
}

impl Counted {
    pub fn new(stream: TcpStream, slot: Slot, hub: Arc<Hub>) -> Self {
        Self { stream, slot, hub }
    }
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(cx, buffer);
        let bytes = buffer.filled().len() - before;
        if bytes > 0
            && let Some(inbox) = self.slot.get()
        {
            inbox.arrived(bytes);
            self.hub.relieve();
        }
        read
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, slices)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever becomes of a connection, the server's total has to come out even.
    #[test]
    fn the_total_follows_every_inbox() {
        let total = Arc::new(AtomicUsize::new(0));
        let (one, other) = (Inbox::counted(total.clone()), Inbox::counted(total.clone()));
        one.arrived(5);
        one.arrived(2);
        other.arrived(4);
        assert_eq!((one.size(), total.load(Relaxed)), (7, 11));
        one.clear();
        one.arrived(1);
        assert_eq!((one.size(), total.load(Relaxed)), (1, 5));
        one.give_up();
        one.arrived(3);
        one.clear();
        assert_eq!((one.size(), total.load(Relaxed)), (0, 4));
        drop(other);
        assert_eq!(total.load(Relaxed), 0);
    }
}
