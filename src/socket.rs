//! One client's WebSocket: requests read in order and handed to the hub, replies written by a
//! task of their own so a slow client never holds the hub's lock.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use futures_util::stream::SplitStream;
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::clean;
use crate::hub::{self, Hub, Newcomer, Place};
use crate::inbox::Inbox;
use crate::outbox::Outbox;
use crate::protocol::{Reason, Reply, Request, VERSION};

/// How long a client may stay silent before the server hangs up. Sonora pings well within it.
const IDLE: Duration = Duration::from_secs(60);
/// How long writing one reply may take before the client counts as gone.
const WRITE: Duration = Duration::from_secs(30);
/// How many messages a client may send at once, and how many a second from then on. A seek key
/// held down sends about thirty a second for as long as it is held.
const BURST: f64 = 200.;
const RATE: f64 = 30.;
/// A message counts once more for every so many bytes, about as much as a state with a full queue
/// takes.
const WEIGHT: f64 = (128 << 10) as f64;
/// How many messages more a request counts for that tells everyone in a session who is in it, or all
/// of the session anew. It takes the server longer, and no client does it often.
const ANNOUNCED: f64 = 10.;
// a host may remove everybody at once without waiting
const _: () = assert!((1. + ANNOUNCED) * 16. <= BURST);

/// Serves one client until it hangs up, goes quiet or falls too far behind, then takes it out of
/// its session.
pub async fn serve(socket: WebSocket, hub: Arc<Hub>, from: IpAddr, inbox: Inbox, outbox: Outbox) {
    let (mut sink, mut stream) = socket.split();
    let replies = outbox.clone();
    let mut writer = tokio::spawn(async move {
        loop {
            let text = replies.next().await;
            let message = Message::Text(text.as_ref().into());
            if !matches!(timeout(WRITE, sink.send(message)).await, Ok(Ok(()))) {
                return;
            }
            replies.written(&text);
        }
    });

    let mut place: Option<Place> = None;
    tokio::select! {
        () = listen(&mut stream, &hub, from, &inbox, &outbox, &mut place) => {}
        () = outbox.overrun() => tracing::warn!("a client is not keeping up, hanging up on it"),
        _ = &mut writer => {}
    }

    if let Some(place) = place.take() {
        hub.leave(&place, false);
    }
    writer.abort();
}

/// Reads the client's requests and hands them to the hub until it hangs up or goes quiet. `place`
/// is where the client is in a session, for whoever ends this.
async fn listen(
    stream: &mut SplitStream<WebSocket>,
    hub: &Hub,
    from: IpAddr,
    inbox: &Inbox,
    outbox: &Outbox,
    place: &mut Option<Place>,
) {
    let mut allowance = Allowance::default();
    let mut quiet = Instant::now() + IDLE;
    while let Ok(Some(Ok(message))) = timeout_at(quiet, next(stream, inbox)).await {
        let text = match message {
            Message::Text(text) => text,
            Message::Close(_) => break,
            // Sonora's own pings are requests, so these keep nobody connected
            Message::Binary(_) | Message::Ping(_) | Message::Pong(_) => {
                allowance.spend(1.).await;
                continue;
            }
        };
        allowance.spend(1. + text.len() as f64 / WEIGHT).await;
        quiet = Instant::now() + IDLE;
        let request = match serde_json::from_str::<Request>(&text) {
            Ok(request) => request,
            Err(error) => {
                tracing::debug!("unreadable request: {error}");
                refuse(outbox, Reason::Invalid, None);
                continue;
            }
        };
        allowance.spend(extra(&request)).await;
        match request {
            Request::Create {
                version,
                name,
                image,
                provider,
                features,
                token,
            } => {
                if version != VERSION {
                    refuse(outbox, Reason::Version, None);
                    continue;
                }
                if let Some(old) = place.take() {
                    hub.leave(&old, true);
                }
                let Some(provider) = clean::slug(provider) else {
                    refuse(outbox, Reason::Invalid, None);
                    continue;
                };
                let newcomer = Newcomer {
                    name: clean::name(&name),
                    image: clean::picture(image),
                    provider: Some(provider.clone()),
                    providers: vec![provider.clone()],
                    features: clean::features(features),
                    token: clean::token(token),
                    was: None,
                };
                match hub.create(newcomer, provider, from, outbox.clone()) {
                    Ok(joined) => *place = Some(joined),
                    Err(reason) => refuse(outbox, reason, None),
                }
            }
            Request::Join {
                version,
                code,
                name,
                image,
                providers,
                provider,
                features,
                token,
                was,
            } => {
                if version != VERSION {
                    refuse(outbox, Reason::Version, None);
                    continue;
                }
                if let Some(old) = place.take() {
                    hub.leave(&old, true);
                }
                let code: String = code.chars().filter(char::is_ascii_digit).collect();
                let newcomer = Newcomer {
                    name: clean::name(&name),
                    image: clean::picture(image),
                    provider: provider.and_then(clean::slug),
                    providers: clean::slugs(providers),
                    features: clean::features(features),
                    token: clean::token(token),
                    was,
                };
                match hub.join(&code, newcomer, from, outbox.clone()) {
                    Ok(joined) => *place = Some(joined),
                    Err((reason, provider)) => refuse(outbox, reason, provider),
                }
            }
            Request::State { state, seq } => match place {
                Some(place) => {
                    if let Err(reason) = hub.share(place, *state, seq) {
                        refuse(outbox, reason, None);
                    }
                }
                None => refuse(outbox, Reason::Invalid, None),
            },
            Request::Leave => {
                if let Some(old) = place.take() {
                    hub.leave(&old, true);
                }
            }
            Request::Provider { provider } => match (&*place, clean::slug(provider)) {
                (Some(place), Some(provider)) => hub.listens(place, provider),
                _ => refuse(outbox, Reason::Invalid, None),
            },
            Request::Kick { member } => match place {
                Some(place) => hub.kick(place, &member),
                None => refuse(outbox, Reason::Invalid, None),
            },
            Request::Ping { t } => outbox.send(&Reply::Pong { t, now: hub::now() }),
        }
        hub.relieve();
    }
}

/// The next message, once the last one is dealt with and its room is free again.
async fn next(
    stream: &mut SplitStream<WebSocket>,
    inbox: &Inbox,
) -> Option<Result<Message, axum::Error>> {
    inbox.clear();
    stream.next().await
}

/// How much more a client may send right now. One that sends more is not read for a while, which
/// holds up nobody else, and loses nothing it sent.
struct Allowance {
    left: f64,
    since: Instant,
}

impl Default for Allowance {
    fn default() -> Self {
        Self {
            left: BURST,
            since: Instant::now(),
        }
    }
}

impl Allowance {
    /// Takes `cost` messages off the allowance, and waits until it holds them.
    async fn spend(&mut self, cost: f64) {
        let earned = self.since.elapsed().as_secs_f64() * RATE;
        self.since = Instant::now();
        self.left = (self.left + earned).min(BURST) - cost;
        if self.left < 0. {
            sleep(Duration::from_secs_f64(-self.left / RATE)).await;
        }
    }
}

/// What `request` counts for on top of being a message.
fn extra(request: &Request) -> f64 {
    match request {
        Request::Create { .. }
        | Request::Join { .. }
        | Request::Provider { .. }
        | Request::Kick { .. } => ANNOUNCED,
        Request::State { .. } | Request::Leave | Request::Ping { .. } => 0.,
    }
}

fn refuse(outbox: &Outbox, reason: Reason, provider: Option<String>) {
    outbox.send(&Reply::Error { reason, provider });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sends a state with a full queue every `gap` for `time` and says how long that took.
    async fn sending(gap: Duration, time: Duration) -> Duration {
        let mut allowance = Allowance::default();
        // the pings an app opens with
        allowance.spend(ANNOUNCED + 11.).await;
        let start = Instant::now();
        let mut due = start;
        while due - start < time {
            tokio::time::sleep_until(due).await;
            allowance.spend(2.).await;
            due += gap;
        }
        start.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_seek_key_is_never_held_up() {
        let second = Duration::from_secs(1);
        assert!(sending(second / 30, second * 5).await <= second * 5);
        // and seeking about for as long as anyone likes
        assert!(sending(second / 12, second * 60).await <= second * 60);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_is_slowed_down_to_the_rate() {
        let mut allowance = Allowance::default();
        let start = Instant::now();
        for _ in 0..1_700 {
            allowance.spend(1.).await;
        }
        let took = start.elapsed().as_secs_f64();
        assert!((49.0..51.0).contains(&took), "{took}");
    }

    /// A few bytes of these make the server write out the whole member list to everybody.
    #[test]
    fn requests_told_to_everybody_cost_more() {
        for request in [
            r#"{ "type": "provider", "provider": "deezer" }"#,
            r#"{ "type": "kick", "member": "m1" }"#,
        ] {
            assert_eq!(extra(&serde_json::from_str(request).unwrap()), ANNOUNCED);
        }
    }
}
