//! Every live session, keyed by its code. The hub is the only place a session changes, and it
//! holds one lock that is never kept across an await, so a request is applied and announced to
//! the members as one step.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::Rng as _;
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::protocol::{CROSS_PROVIDER, Member, Playback, Reason, Reply};

/// Where a connection's replies go, already serialized.
pub type Outbox = mpsc::Sender<Arc<str>>;

/// How many people one session takes.
const MAX_MEMBERS: usize = 16;
/// How many sessions the server holds at once.
const MAX_SESSIONS: usize = 10_000;
/// How many upcoming tracks a shared state keeps. The rest are dropped.
const MAX_UPCOMING: usize = 100;
/// How long a session outlives its last member, so a client whose connection dropped can come
/// back to it with the same code.
const LINGER: Duration = Duration::from_secs(120);
/// How many codes one address may get wrong within `MISS_WINDOW` before it is turned away.
const MISSES: u32 = 20;
const MISS_WINDOW: Duration = Duration::from_secs(600);
/// How many live sessions one address may have started. An address is a whole IPv6 `/64`, which
/// one household or one attacker holds all of.
const HOSTED: usize = 3;
/// How many connections one address may hold open at once.
const CONNECTIONS: usize = 32;
/// What Sonora puts before the id of a file on the listener's own disk. Such a track means
/// nothing to anyone else, so it is never shared.
const LOCAL_PREFIX: &str = "local:";

/// The sessions, behind one lock.
pub struct Hub {
    inner: Mutex<Inner>,
    /// How many connections the whole server holds open at once. It is what bounds the memory
    /// the server takes, since every connection keeps buffers and a queue of its own.
    capacity: usize,
}

#[derive(Default)]
struct Inner {
    sessions: HashMap<String, Session>,
    /// The number the next member id is made from.
    next: u64,
    /// Wrong codes per address, for rate limiting.
    misses: HashMap<IpAddr, Misses>,
    /// Open connections per address.
    connections: HashMap<IpAddr, usize>,
    /// Open connections in all.
    open: usize,
}

struct Misses {
    since: Instant,
    count: u32,
}

struct Session {
    provider: String,
    /// What the session asks of every member by now. It starts empty and only grows, as a
    /// member joining on another provider makes [`CROSS_PROVIDER`] a condition of the session:
    /// the members already in it have played songs of several providers, so one that cannot
    /// must not come in after them.
    needs: Vec<String>,
    /// The members in the order they came. The host is always among them unless it is empty.
    members: Vec<Seat>,
    state: Option<Playback>,
    /// When the last member left, while nobody is in the session.
    emptied: Option<Instant>,
    /// The address that started the session, which counts against its `HOSTED`.
    origin: IpAddr,
}

struct Seat {
    id: String,
    name: String,
    image: Option<String>,
    provider: Option<String>,
    /// What this member's app said it can do, which decides what the session may ask of
    /// everyone once a later member needs it.
    features: Vec<String>,
    host: bool,
    outbox: Outbox,
}

impl Seat {
    /// Whether this member's app listed `feature`.
    fn can(&self, feature: &str) -> bool {
        self.features.iter().any(|listed| listed == feature)
    }
}

/// The session and member a connection stands for, which it hands back on every later request.
#[derive(Clone, Debug)]
pub struct Place {
    pub code: String,
    pub member: String,
}

/// Why a connection was turned away before it opened.
pub enum Turned {
    /// The server holds as many connections as it takes.
    Full,
    /// The address holds as many as one address may.
    Address,
}

/// Who starts or joins a session: everything their request said about them.
pub struct Newcomer {
    pub name: String,
    pub image: Option<String>,
    /// The provider they listen on, when they said.
    pub provider: Option<String>,
    /// The providers they have an account for, so a session they cannot listen to on their own
    /// provider can still be joined on its one.
    pub providers: Vec<String>,
    /// What their app said it can do, such as [`CROSS_PROVIDER`].
    pub features: Vec<String>,
}

impl Newcomer {
    /// Whether their app listed `feature`.
    fn can(&self, feature: &str) -> bool {
        self.features.iter().any(|listed| listed == feature)
    }

    /// Whether they have an account for `provider`.
    fn has(&self, provider: &str) -> bool {
        self.providers.iter().any(|slug| slug == provider)
    }
}

/// Why a join failed, with the session's provider when the client lacks it.
pub type Refusal = (Reason, Option<String>);

impl Hub {
    /// A hub that holds at most `capacity` connections open at once.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::default(),
            capacity,
        }
    }

    /// Opens a session with the sender as its host and tells it the code.
    pub fn create(
        &self,
        newcomer: Newcomer,
        provider: String,
        from: IpAddr,
        outbox: Outbox,
    ) -> Result<Place, Reason> {
        let origin = address(from);
        let mut inner = self.lock();
        if inner.sessions.len() >= MAX_SESSIONS {
            return Err(Reason::Busy);
        }
        let hosted = inner
            .sessions
            .values()
            .filter(|session| session.origin == origin)
            .count();
        if hosted >= HOSTED {
            return Err(Reason::TooMany);
        }
        let code = loop {
            let code = format!("{:06}", rand::rng().random_range(0..1_000_000));
            if !inner.sessions.contains_key(&code) {
                break code;
            }
        };
        let member = inner.member_id();
        let session = Session {
            provider,
            needs: Vec::new(),
            members: vec![Seat {
                id: member.clone(),
                name: newcomer.name,
                image: newcomer.image,
                provider: newcomer.provider,
                features: newcomer.features,
                host: true,
                outbox,
            }],
            state: None,
            emptied: None,
            origin,
        };
        session.welcome(&code, &member);
        tracing::info!(provider = %session.provider, "session {code} created");
        inner.sessions.insert(code.clone(), session);
        Ok(Place { code, member })
    }

    /// Adds the sender to the session `code` names, on its own provider where the session can
    /// take one more, and on the session's where it cannot. The first to come back to a session
    /// that emptied becomes its host.
    pub fn join(
        &self,
        code: &str,
        newcomer: Newcomer,
        from: IpAddr,
        outbox: Outbox,
    ) -> Result<Place, Refusal> {
        let from = address(from);
        let mut inner = self.lock();
        if inner
            .misses
            .get(&from)
            .is_some_and(|misses| misses.since.elapsed() < MISS_WINDOW && misses.count >= MISSES)
        {
            return Err((Reason::RateLimited, None));
        }
        if !inner.sessions.contains_key(code) {
            inner.miss(from);
            return Err((Reason::NotFound, None));
        }
        let member = inner.member_id();
        let session = inner.sessions.get_mut(code).expect("checked above");
        if session.members.len() >= MAX_MEMBERS {
            return Err((Reason::Full, None));
        }
        let listens_elsewhere = newcomer
            .provider
            .as_ref()
            .is_some_and(|slug| *slug != session.provider);
        // a session already playing songs of several providers takes nobody who cannot find them
        if session.asks(CROSS_PROVIDER) && !newcomer.can(CROSS_PROVIDER) {
            return Err((Reason::Unsupported, None));
        }
        // the sender keeps its own provider once every member can find the others' songs on
        // theirs, else it joins on the session's, and failing both it has nothing to listen on
        let on_its_own = listens_elsewhere
            && newcomer.can(CROSS_PROVIDER)
            && session.members.iter().all(|seat| seat.can(CROSS_PROVIDER));
        if !on_its_own && !newcomer.has(&session.provider) {
            return Err((Reason::Provider, Some(session.provider.clone())));
        }
        if on_its_own && !session.asks(CROSS_PROVIDER) {
            session.needs.push(CROSS_PROVIDER.to_owned());
            tracing::info!("session {code} now spans several providers");
        }
        session.members.push(Seat {
            id: member.clone(),
            name: newcomer.name,
            image: newcomer.image,
            provider: newcomer.provider,
            features: newcomer.features,
            host: session.members.is_empty(),
            outbox,
        });
        session.emptied = None;
        session.welcome(code, &member);
        session.announce_members(Some(&member));
        tracing::info!(members = session.members.len(), "session {code} joined");
        Ok(Place {
            code: code.to_owned(),
            member,
        })
    }

    /// Takes what plays on the member at `place` as the session's and tells every member, the
    /// sender included, so all of them see the states in one order. Local files are left out, and
    /// a local track playing stands for nothing shared.
    pub fn share(&self, place: &Place, mut state: Playback, seq: u64) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.code) else {
            return;
        };
        if !session.members.iter().any(|seat| seat.id == place.member) {
            return;
        }
        if state.track.as_ref().is_some_and(local) {
            state.track = None;
        }
        // the hand-queued marks follow their tracks as local files drop out
        let (upcoming, queued): (Vec<_>, Vec<_>) = std::mem::take(&mut state.upcoming)
            .into_iter()
            .enumerate()
            .filter(|(_, track)| !local(track))
            .take(MAX_UPCOMING)
            .map(|(index, track)| (track, state.queued.contains(&index)))
            .unzip();
        state.upcoming = upcoming;
        state
            .track
            .iter_mut()
            .chain(&mut state.upcoming)
            .for_each(screen);
        state.queued = queued
            .into_iter()
            .enumerate()
            .filter_map(|(index, queued)| queued.then_some(index))
            .collect();
        state.at = now();
        session.state = Some(state.clone());
        session.broadcast(
            &Reply::State {
                state,
                by: place.member.clone(),
                seq,
            },
            None,
        );
    }

    /// Takes the member at `place` out of its session. A host leaving on purpose ends the
    /// session for everyone, while a host whose connection dropped hands over to whoever came
    /// next.
    pub fn leave(&self, place: &Place, deliberate: bool) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.code) else {
            return;
        };
        let Some(at) = session
            .members
            .iter()
            .position(|seat| seat.id == place.member)
        else {
            return;
        };
        let seat = session.members.remove(at);
        if seat.host && deliberate {
            session.broadcast(&Reply::Ended, None);
            inner.sessions.remove(&place.code);
            tracing::info!("session {} ended by its host", place.code);
            return;
        }
        if session.members.is_empty() {
            session.emptied = Some(Instant::now());
            tracing::info!("session {} emptied", place.code);
            return;
        }
        if seat.host {
            session.members[0].host = true;
        }
        session.announce_members(None);
    }

    /// Notes that the member at `place` listens on `provider` now and tells everyone. Moving to
    /// another provider than the session's makes [`CROSS_PROVIDER`] a condition of the session,
    /// the way joining on one does, and is turned down where a member could not follow.
    pub fn listens(&self, place: &Place, provider: String) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.code) else {
            return;
        };
        if !session
            .members
            .iter()
            .any(|seat| seat.id == place.member && seat.provider.as_ref() != Some(&provider))
        {
            return;
        }
        let elsewhere = provider != session.provider;
        if elsewhere
            && !session.asks(CROSS_PROVIDER)
            && !session.members.iter().all(|seat| seat.can(CROSS_PROVIDER))
        {
            tracing::info!(
                "session {} keeps to {}, a member cannot match songs across providers",
                place.code,
                session.provider
            );
            return;
        }
        if elsewhere && !session.asks(CROSS_PROVIDER) {
            session.needs.push(CROSS_PROVIDER.to_owned());
            tracing::info!("session {} now spans several providers", place.code);
        }
        if let Some(seat) = session
            .members
            .iter_mut()
            .find(|seat| seat.id == place.member)
        {
            seat.provider = Some(provider);
        }
        session.announce_members(None);
    }

    /// Takes `member` out of the session when the member at `place` hosts it, and tells them so.
    /// A request from anyone else, or about the host itself, changes nothing.
    pub fn kick(&self, place: &Place, member: &str) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.code) else {
            return;
        };
        let hosting = session
            .members
            .iter()
            .any(|seat| seat.id == place.member && seat.host);
        if !hosting || member == place.member {
            return;
        }
        let Some(at) = session.members.iter().position(|seat| seat.id == member) else {
            return;
        };
        let seat = session.members.remove(at);
        send(&seat.outbox, &Reply::Kicked);
        session.announce_members(None);
        tracing::info!(
            members = session.members.len(),
            "session {} lost a member to its host",
            place.code
        );
    }

    /// Lets one more connection in from `from`, unless the server is full or that address holds
    /// `CONNECTIONS` open already. The connection counts until the admission is dropped.
    pub fn admit(self: &Arc<Self>, from: IpAddr) -> Result<Admission, Turned> {
        let from = address(from);
        let mut inner = self.lock();
        if inner.open >= self.capacity {
            return Err(Turned::Full);
        }
        let open = inner.connections.entry(from).or_default();
        if *open >= CONNECTIONS {
            return Err(Turned::Address);
        }
        *open += 1;
        inner.open += 1;
        Ok(Admission {
            hub: self.clone(),
            from,
        })
    }

    /// Forgets sessions nobody came back to and misses old enough not to count.
    pub fn sweep(&self) {
        let mut inner = self.lock();
        let before = inner.sessions.len();
        inner.sessions.retain(|_, session| {
            session
                .emptied
                .is_none_or(|emptied| emptied.elapsed() < LINGER)
        });
        inner
            .misses
            .retain(|_, misses| misses.since.elapsed() < MISS_WINDOW);
        let gone = before - inner.sessions.len();
        if gone > 0 {
            tracing::info!(live = inner.sessions.len(), "{gone} empty sessions closed");
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Inner {
    fn member_id(&mut self) -> String {
        self.next += 1;
        format!("m{}", self.next)
    }

    fn miss(&mut self, from: IpAddr) {
        let misses = self.misses.entry(from).or_insert(Misses {
            since: Instant::now(),
            count: 0,
        });
        if misses.since.elapsed() >= MISS_WINDOW {
            *misses = Misses {
                since: Instant::now(),
                count: 0,
            };
        }
        misses.count += 1;
    }
}

impl Session {
    /// Whether the session asks `feature` of every member.
    fn asks(&self, feature: &str) -> bool {
        self.needs.iter().any(|asked| asked == feature)
    }

    fn members(&self) -> Vec<Member> {
        self.members
            .iter()
            .map(|seat| Member {
                id: seat.id.clone(),
                name: seat.name.clone(),
                image: seat.image.clone(),
                host: seat.host,
                provider: seat.provider.clone(),
                features: seat.features.clone(),
            })
            .collect()
    }

    /// Tells `member`, who just came, everything about the session.
    fn welcome(&self, code: &str, member: &str) {
        let reply = Reply::Joined {
            code: code.to_owned(),
            provider: self.provider.clone(),
            needs: self.needs.clone(),
            you: member.to_owned(),
            members: self.members(),
            state: self.state.clone(),
            now: now(),
        };
        if let Some(seat) = self.members.iter().find(|seat| seat.id == member) {
            send(&seat.outbox, &reply);
        }
    }

    /// Tells everyone but `except` who is in the session and what it asks of them.
    fn announce_members(&self, except: Option<&str>) {
        self.broadcast(
            &Reply::Members {
                members: self.members(),
                needs: self.needs.clone(),
            },
            except,
        );
    }

    /// Sends `reply` to every member but `except`.
    fn broadcast(&self, reply: &Reply, except: Option<&str>) {
        let Some(text) = encode(reply) else {
            return;
        };
        for seat in &self.members {
            if Some(seat.id.as_str()) != except {
                deliver(&seat.outbox, text.clone());
            }
        }
    }
}

/// Sends one reply to one connection.
pub fn send(outbox: &Outbox, reply: &Reply) {
    if let Some(text) = encode(reply) {
        deliver(outbox, text);
    }
}

/// The server's clock in milliseconds since the Unix epoch.
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

fn encode(reply: &Reply) -> Option<Arc<str>> {
    match serde_json::to_string(reply) {
        Ok(text) => Some(text.into()),
        Err(error) => {
            tracing::error!("cannot encode a reply: {error}");
            None
        }
    }
}

/// Queues `text` for a connection. One too slow to keep up loses the message rather than
/// holding up everyone else.
fn deliver(outbox: &Outbox, text: Arc<str>) {
    if let Err(mpsc::error::TrySendError::Full(_)) = outbox.try_send(text) {
        tracing::warn!("a client is not keeping up, a message was dropped");
    }
}

/// Whether a track is a file on its sharer's disk.
fn local(track: &Value) -> bool {
    track
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|id| id.starts_with(LOCAL_PREFIX))
}

/// Takes the pictures off a track that do not lie on the web behind https. Every member's app
/// loads them unasked, and would open a file or an address on its own network the same way.
/// An `added_by` that is no object goes whole, since an app reads a list as one too.
fn screen(track: &mut Value) {
    let Some(track) = track.as_object_mut() else {
        return;
    };
    drop_unsafe(track, "cover");
    match track.get_mut("added_by") {
        Some(Value::Object(person)) => drop_unsafe(person, "avatar"),
        Some(_) => {
            track.remove("added_by");
        }
        None => {}
    }
}

/// Removes the picture `fields` holds under `key` unless it is an https address.
fn drop_unsafe(fields: &mut Map<String, Value>, key: &str) {
    if !fields.get(key).and_then(Value::as_str).is_some_and(secure) {
        fields.remove(key);
    }
}

/// Whether a picture's address may be passed on to the other members.
pub fn secure(address: &str) -> bool {
    address.starts_with("https://")
}

/// One open connection, counted against its address until it is dropped.
pub struct Admission {
    hub: Arc<Hub>,
    from: IpAddr,
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut inner = self.hub.lock();
        inner.open = inner.open.saturating_sub(1);
        if let Some(open) = inner.connections.get_mut(&self.from) {
            *open = open.saturating_sub(1);
            if *open == 0 {
                inner.connections.remove(&self.from);
            }
        }
    }
}

/// The address limits count against: an IPv4 address as it is, and an IPv6 one by its `/64`,
/// since a single network hands out the rest of it freely.
fn address(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => {
                let mut segments = v6.segments();
                segments[4..].fill(0);
                IpAddr::V6(std::net::Ipv6Addr::from(segments))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn hub() -> Arc<Hub> {
        Arc::new(Hub::new(16))
    }

    fn outbox() -> Outbox {
        mpsc::channel(16).0
    }

    fn here() -> IpAddr {
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
    }

    /// Someone listening on `provider`, with an account for each of `providers`, whose app can
    /// match songs across providers when `matching` says so.
    fn newcomer(provider: &str, providers: &[&str], matching: bool) -> Newcomer {
        Newcomer {
            name: "Listener".to_owned(),
            image: None,
            provider: Some(provider.to_owned()),
            providers: providers.iter().map(|slug| (*slug).to_string()).collect(),
            features: match matching {
                true => vec![CROSS_PROVIDER.to_owned()],
                false => Vec::new(),
            },
        }
    }

    /// Opens a session on `provider`, hosted by an app that can match when `matching` says so.
    fn session(hub: &Arc<Hub>, provider: &str, matching: bool) -> String {
        hub.create(
            newcomer(provider, &[provider], matching),
            provider.to_owned(),
            here(),
            outbox(),
        )
        .expect("the session opens")
        .code
    }

    /// What the session asks of its members.
    fn needs(hub: &Arc<Hub>, code: &str) -> Vec<String> {
        hub.lock().sessions[code].needs.clone()
    }

    /// Which provider each member listens on, in the order they came.
    fn listening(hub: &Arc<Hub>, code: &str) -> Vec<Option<String>> {
        hub.lock().sessions[code]
            .members
            .iter()
            .map(|seat| seat.provider.clone())
            .collect()
    }

    /// A session asks nothing of its members while they all listen on its own provider, so an
    /// app that knows nothing of matching still joins one a newer app opened.
    #[test]
    fn a_member_on_the_sessions_provider_joins_without_matching() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        hub.join(
            &code,
            newcomer("spotify", &["spotify"], false),
            here(),
            outbox(),
        )
        .expect("the member joins");
        assert_eq!(needs(&hub, &code), Vec::<String>::new());
    }

    /// A member listening elsewhere keeps its own provider and makes matching a condition of
    /// the session from then on.
    #[test]
    fn a_member_listening_elsewhere_makes_the_session_span_providers() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        hub.join(
            &code,
            newcomer("deezer", &["deezer"], true),
            here(),
            outbox(),
        )
        .expect("the member joins");
        assert_eq!(needs(&hub, &code), vec![CROSS_PROVIDER.to_owned()]);
        assert_eq!(
            listening(&hub, &code),
            vec![Some("spotify".to_owned()), Some("deezer".to_owned())]
        );
    }

    /// Once the session spans providers, an app that cannot find the others' songs is turned
    /// away rather than let in to hear tracks it cannot play.
    #[test]
    fn a_session_spanning_providers_turns_away_an_app_that_cannot_match() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        hub.join(
            &code,
            newcomer("deezer", &["deezer"], true),
            here(),
            outbox(),
        )
        .expect("the member joins");
        let refused = hub.join(
            &code,
            newcomer("spotify", &["spotify"], false),
            here(),
            outbox(),
        );
        assert!(matches!(refused, Err((Reason::Unsupported, None))));
    }

    /// A member of another provider joins on the session's own one when a member already in it
    /// could not have found its songs, rather than take the session somewhere nobody follows.
    #[test]
    fn another_provider_joins_on_the_sessions_one_while_a_member_cannot_match() {
        let hub = hub();
        let code = session(&hub, "spotify", false);
        hub.join(
            &code,
            newcomer("deezer", &["deezer", "spotify"], true),
            here(),
            outbox(),
        )
        .expect("the member joins");
        assert_eq!(needs(&hub, &code), Vec::<String>::new());
    }

    /// Nothing is left to listen on: another provider, no account for the session's, and a
    /// member who cannot match.
    #[test]
    fn a_member_with_nothing_to_listen_on_is_turned_away() {
        let hub = hub();
        let code = session(&hub, "spotify", false);
        let refused = hub.join(
            &code,
            newcomer("deezer", &["deezer"], true),
            here(),
            outbox(),
        );
        assert!(matches!(refused, Err((Reason::Provider, Some(ref slug))) if slug == "spotify"));
    }

    /// Moving to another provider inside the session makes matching a condition of it, so the
    /// members who stayed are told and nobody joins later who cannot follow.
    #[test]
    fn moving_to_another_provider_makes_the_session_span_providers() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        let place = hub
            .join(
                &code,
                newcomer("spotify", &["spotify", "deezer"], true),
                here(),
                outbox(),
            )
            .expect("the member joins");
        hub.listens(&place, "deezer".to_owned());
        assert_eq!(needs(&hub, &code), vec![CROSS_PROVIDER.to_owned()]);
        assert_eq!(
            listening(&hub, &code),
            vec![Some("spotify".to_owned()), Some("deezer".to_owned())]
        );
    }

    /// A member cannot drag the session onto a provider another member could not have followed
    /// it to.
    #[test]
    fn moving_to_another_provider_is_turned_down_while_a_member_cannot_match() {
        let hub = hub();
        let code = session(&hub, "spotify", false);
        let place = hub
            .join(
                &code,
                newcomer("spotify", &["spotify", "deezer"], true),
                here(),
                outbox(),
            )
            .expect("the member joins");
        hub.listens(&place, "deezer".to_owned());
        assert_eq!(needs(&hub, &code), Vec::<String>::new());
        assert_eq!(
            listening(&hub, &code),
            vec![Some("spotify".to_owned()), Some("spotify".to_owned())]
        );
    }

    /// An app signed in nowhere has no provider and no account, so it never reaches a session.
    #[test]
    fn an_app_signed_in_nowhere_is_turned_away() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        let mut nobody = newcomer("spotify", &[], true);
        nobody.provider = None;
        let refused = hub.join(&code, nobody, here(), outbox());
        assert!(matches!(refused, Err((Reason::Provider, Some(_)))));
    }

    /// Every member's app loads what a shared track names, so a file or a plain http address on
    /// it reaches nobody, whether the song plays or waits.
    #[test]
    fn a_shared_track_carries_only_https_pictures() {
        let hub = hub();
        let place = hub
            .create(
                newcomer("spotify", &["spotify"], true),
                "spotify".to_owned(),
                here(),
                outbox(),
            )
            .expect("the session opens");
        let song = |address: Value| {
            json!({
                "id": "a",
                "name": "Blue Monday",
                "cover": address,
                "added_by": { "id": "b", "name": "Someone", "avatar": address },
            })
        };
        let bare = json!({
            "id": "a",
            "name": "Blue Monday",
            "added_by": { "id": "b", "name": "Someone" },
        });
        let good = song(json!("https://i.scdn.co/image/a"));
        for bad in [
            json!("file:///dev/zero"),
            json!("file://\\\\evil.example\\share\\a.png"),
            json!("http://192.168.1.1/a"),
            json!(["https://i.scdn.co/image/a"]),
        ] {
            let state = Playback {
                track: Some(song(bad.clone())),
                upcoming: vec![good.clone(), song(bad)],
                queued: Vec::new(),
                playing: true,
                position: 0,
                at: 0,
            };
            hub.share(&place, state, 1);
            let shared = hub.lock().sessions[&place.code].state.clone().unwrap();
            assert_eq!(shared.track.as_ref(), Some(&bare));
            assert_eq!(shared.upcoming, vec![good.clone(), bare.clone()]);
        }
    }

    /// An app reads a list as a person too, so one cannot carry a picture past the server.
    #[test]
    fn a_person_sent_as_a_list_is_dropped() {
        let mut track = json!({ "id": "a", "added_by": ["b", "Someone", "file:///dev/zero"] });
        screen(&mut track);
        assert_eq!(track, json!({ "id": "a" }));
    }
}
