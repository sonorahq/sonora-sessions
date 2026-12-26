//! The replies waiting for one connection. A client that reads slowly must cost the server only
//! so much, and must not hold up anyone else. It is spared the news that newer ones have made
//! old, and when even the rest is too much its connection ends. Sonora comes back by itself and
//! is told the session anew, where a reply left out would have kept it out of step.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

/// How many replies wait for one connection. Small ones are told in one go for as many requests as
/// a client may send at once.
const REPLIES: usize = 512;
/// How many bytes of replies wait for one connection, the one being written included. It has
/// room for the largest reply more than twice.
const BYTES: usize = 2 << 20;

/// Where the hub leaves replies for a connection, already serialized.
#[derive(Clone, Default)]
pub struct Outbox(Arc<Shared>);

#[derive(Default)]
struct Shared {
    waiting: Mutex<Waiting>,
    arrived: Notify,
    overrun: Notify,
    /// What waits in every outbox of the server together, in bytes.
    total: Arc<AtomicUsize>,
}

#[derive(Default)]
struct Waiting {
    /// In the order they go out, each with what it is news of, if newer news replaces it.
    replies: VecDeque<(Arc<str>, Option<Arc<str>>)>,
    bytes: usize,
    /// Whether the connection was given up. Nothing more is kept for it.
    closed: bool,
}

impl Outbox {
    /// An outbox whose bytes count towards `total` as well.
    pub fn counted(total: Arc<AtomicUsize>) -> Self {
        Self(Arc::new(Shared {
            waiting: Mutex::default(),
            arrived: Notify::new(),
            overrun: Notify::new(),
            total,
        }))
    }

    /// Leaves `text` for the connection, or gives the connection up when too much waits already.
    pub fn deliver(&self, text: Arc<str>) {
        self.push(text, None);
    }

    /// Leaves `text` for the connection in place of whatever older news of the same `subject`
    /// still waits.
    pub fn update(&self, text: Arc<str>, subject: Arc<str>) {
        self.push(text, Some(subject));
    }

    fn push(&self, text: Arc<str>, subject: Option<Arc<str>>) {
        let mut waiting = self.waiting();
        if waiting.closed {
            return;
        }
        if subject.is_some()
            && let Some(at) = waiting.replies.iter().position(|(_, of)| *of == subject)
            && let Some((old, _)) = waiting.replies.remove(at)
        {
            self.free(&mut waiting, old.len());
        }
        if waiting.bytes + text.len() > BYTES || waiting.replies.len() >= REPLIES {
            return self.close(&mut waiting);
        }
        waiting.bytes += text.len();
        self.0.total.fetch_add(text.len(), Relaxed);
        waiting.replies.push_back((text, subject));
        self.0.arrived.notify_one();
    }

    /// How many bytes wait for the connection now.
    pub fn size(&self) -> usize {
        self.waiting().bytes
    }

    /// Gives the connection up and forgets what waits for it.
    pub fn give_up(&self) {
        self.close(&mut self.waiting());
    }

    fn close(&self, waiting: &mut Waiting) {
        waiting.closed = true;
        waiting.replies.clear();
        let bytes = waiting.bytes;
        self.free(waiting, bytes);
        self.0.overrun.notify_one();
    }

    fn free(&self, waiting: &mut Waiting, bytes: usize) {
        waiting.bytes -= bytes;
        self.0.total.fetch_sub(bytes, Relaxed);
    }

    /// Resolves once the connection was given up, mostly since the client fell too far behind.
    pub async fn overrun(&self) {
        self.0.overrun.notified().await;
    }

    /// The next reply to write, once there is one. Only the connection itself asks.
    pub async fn next(&self) -> Arc<str> {
        loop {
            let next = self.waiting().replies.pop_front();
            if let Some((text, _)) = next {
                return text;
            }
            self.0.arrived.notified().await;
        }
    }

    /// Makes room again for as much as `text` took, once it is written.
    pub fn written(&self, text: &str) {
        let mut waiting = self.waiting();
        if !waiting.closed {
            self.free(&mut waiting, text.len());
        }
    }

    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.0
            .waiting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Takes everything that waits now, read.
    #[cfg(test)]
    pub fn heard(&self) -> Vec<serde_json::Value> {
        let mut waiting = self.waiting();
        let texts = std::mem::take(&mut waiting.replies);
        let bytes = waiting.bytes;
        self.free(&mut waiting, bytes);
        texts
            .iter()
            .map(|(text, _)| serde_json::from_str(text).unwrap())
            .collect()
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        let waiting = self.waiting.get_mut();
        let waiting = waiting.unwrap_or_else(|poisoned| poisoned.into_inner());
        self.total.fetch_sub(waiting.bytes, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn gave_up(outbox: &Outbox) -> bool {
        tokio::time::timeout(Duration::from_millis(20), outbox.overrun())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn a_client_that_reads_nothing_is_given_up() {
        let outbox = Outbox::default();
        for _ in 0..4 {
            outbox.deliver("x".repeat(BYTES / 4).into());
        }
        assert!(!gave_up(&outbox).await);
        // what is being written still counts
        outbox.next().await;
        outbox.deliver("x".into());
        assert!(gave_up(&outbox).await);
    }

    #[tokio::test]
    async fn a_client_that_reads_along_is_kept() {
        let outbox = Outbox::default();
        for _ in 0..200 {
            outbox.deliver("x".repeat(BYTES / 2).into());
            let text = outbox.next().await;
            outbox.written(&text);
        }
        assert!(!gave_up(&outbox).await);
    }

    /// Whatever becomes of a connection, the server's total has to come out even.
    #[tokio::test]
    async fn the_total_follows_every_outbox() {
        let total = Arc::new(AtomicUsize::new(0));
        let (one, other) = (
            Outbox::counted(total.clone()),
            Outbox::counted(total.clone()),
        );
        one.update("12345".into(), "a".into());
        one.update("123".into(), "a".into());
        other.deliver("1234".into());
        assert_eq!(total.load(Relaxed), 7);
        let text = one.next().await;
        assert_eq!(total.load(Relaxed), 7);
        one.written(&text);
        assert_eq!(total.load(Relaxed), 4);
        one.deliver("12".into());
        let text = one.next().await;
        one.deliver("12".into());
        one.give_up();
        one.deliver("12".into());
        one.written(&text);
        assert_eq!((one.size(), total.load(Relaxed)), (0, 4));
        assert!(gave_up(&one).await);
        drop(other);
        assert_eq!(total.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn many_small_replies_count_too() {
        let outbox = Outbox::default();
        for _ in 0..=REPLIES {
            outbox.deliver("x".into());
        }
        assert!(gave_up(&outbox).await);
    }

    /// Someone dragging about in a song must not cost a member on a slow line the session.
    #[tokio::test]
    async fn a_slow_client_hears_the_newest_state_of_each_member() {
        let outbox = Outbox::default();
        let state = |by: &str, seq: usize| {
            let text = format!("{by}{seq}{}", " ".repeat(BYTES / 8));
            outbox.update(text.into(), by.into());
        };
        for seq in 0..100 {
            state("a", seq);
        }
        outbox.deliver("members".into());
        state("b", 0);
        state("a", 100);
        assert!(!gave_up(&outbox).await);
        for expected in ["members", "b0", "a100"] {
            assert_eq!(outbox.next().await.trim_end(), expected);
        }
    }
}
