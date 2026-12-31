//! Every live session, keyed by its code. The hub is the only place a session changes, and it
//! holds one lock that is never kept across an await, so a request is applied and announced to
//! the members as one step.

use std::collections::{BinaryHeap, HashMap};
use std::net::{IpAddr, Ipv6Addr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::Rng as _;
use serde::{Deserialize, Serialize};

use crate::clean;
use crate::inbox::Inbox;
use crate::outbox::Outbox;
use crate::protocol::{CROSS_PROVIDER, Encoded, Member, Playback, Reason, Reply};

/// How many people one session takes.
const MAX_MEMBERS: usize = 16;
/// How many sessions the server holds at once.
const MAX_SESSIONS: usize = 10_000;
/// The largest state a session keeps, in bytes. With everything else a newcomer is told it stays
/// under the 1 MiB that Sonora reads, so nobody is kept out by what plays in the session.
const MAX_STATE: usize = 640 << 10;
/// How many bytes the states of all sessions may take together before a new session is turned
/// away and an old one's state may only grow to its fair share of them. So they never take more
/// than twice as much, and nobody with a queue of common size is held back by what others keep.
const KEPT: usize = 1 << 30;
/// How many bytes of replies and of messages not complete yet may wait for all clients together. Past
/// it whoever leaves the most waiting is hung up on, until no more than three quarters are left. The process takes about half
/// as much again, since what is being written is copied.
const WAITING: usize = 3 << 29;
/// How many codes there are, all of six digits.
const CODES: u32 = 1_000_000;
/// How many codes out of use lead to one session. Only a host who removes that many people within
/// `LINGER` ever reaches it.
const RETIRED: usize = 8;
/// How many codes are tried before the server gives up on finding a free one.
const TRIES: usize = 64;
// with most codes free, a free one is found at once
const _: () = assert!(MAX_SESSIONS * (RETIRED + 1) < CODES as usize / 10);
/// How long a session outlives its last member, so a client whose connection dropped can come
/// back to it with the same code. A member who dropped is remembered as long.
const LINGER: Duration = Duration::from_secs(120);
/// How long a host whose connection dropped can come back as the host. Sonora tries again five
/// times within it.
const GRACE: Duration = Duration::from_secs(60);
/// How long one person may be alone in a session before it ends.
const ALONE: Duration = Duration::from_secs(15 * 60);
/// How long after a member is told a session anew the state it answers with is not taken.
const SETTLE: Duration = Duration::from_secs(5);
/// How many codes one address may get wrong within `MISS_WINDOW` before it is turned away.
const MISSES: usize = 20;
/// How many it may get wrong while the whole server hears more than `STRAIN` wrong codes, which
/// means somebody is trying codes from many addresses. A code that is right is never held back
/// by what others do.
const STRAINED_MISSES: usize = 5;
const STRAIN: usize = 1_000;
const MISS_WINDOW: Duration = Duration::from_secs(600);
/// How many live sessions one address may have started.
const HOSTED: usize = 3;
/// How many connections one address may hold open at once.
const CONNECTIONS: usize = 32;
/// How many times the allowance of one address a whole site gets, which many households may share.
const SITE: usize = 8;
/// How many times the allowance of one address a whole provider gets. It takes the full allowance
/// of 16 sites to use it up, so no customer takes the others' part.
const PROVIDER: usize = 128;

/// A part of the internet that the limits count against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Network {
    /// An IPv4 address, or the IPv6 `/64` one household or one attacker holds all of.
    Address(IpAddr),
    /// An IPv6 `/48`, which providers hand out whole and which holds 65 536 of those.
    Site(Ipv6Addr),
    /// An IPv6 `/32`, the least a provider is given, which holds 65 536 sites. Many customers
    /// share one.
    Provider(Ipv6Addr),
}

impl Network {
    /// Everything a connection from `ip` counts against.
    fn of(ip: IpAddr) -> impl Iterator<Item = Self> {
        let (address, wider) = match ip.to_canonical() {
            IpAddr::V4(v4) => (IpAddr::V4(v4), None),
            IpAddr::V6(v6) => {
                let cut =
                    |bits: u32| Ipv6Addr::from_bits(v6.to_bits() & (u128::MAX << (128 - bits)));
                let wider = [Self::Site(cut(48)), Self::Provider(cut(32))];
                (IpAddr::V6(cut(64)), Some(wider))
            }
        };
        std::iter::once(Self::Address(address)).chain(wider.into_iter().flatten())
    }

    /// The widest part of the internet around `ip` that one household or company may hold all of.
    /// A provider is wider, but strangers share it.
    fn whole(ip: IpAddr) -> Self {
        Self::of(ip)
            .take_while(|network| !matches!(network, Self::Provider(_)))
            .last()
            .expect("every address is a network of its own")
    }

    /// How much it is allowed where one address is allowed `each`.
    fn allowed(self, each: usize) -> usize {
        match self {
            Self::Address(_) => each,
            Self::Site(_) => each * SITE,
            Self::Provider(_) => each * PROVIDER,
        }
    }
}

/// The sessions, behind one lock.
pub struct Hub {
    inner: Mutex<Inner>,
    /// How many connections the whole server holds open at once. It is what bounds the memory
    /// the server takes, since every connection keeps buffers and a queue of its own.
    capacity: usize,
    /// `KEPT` and `WAITING`, which a test makes smaller.
    kept: usize,
    waiting: usize,
    /// What waits in the inbox and outbox of every open connection together, in bytes.
    total: Arc<AtomicUsize>,
}

#[derive(Default)]
struct Inner {
    sessions: HashMap<u64, Session>,
    /// The session each code leads to, codes from before a member was removed included.
    codes: HashMap<String, u64>,
    /// The number the next session or member is made from.
    next: u64,
    /// Wrong codes per network, for rate limiting.
    misses: HashMap<Network, Misses>,
    /// Wrong codes in all.
    missed: Misses,
    /// Open connections per network.
    connections: HashMap<Network, usize>,
    /// Every open connection by its number, with who holds it and what waits for it.
    open: HashMap<u64, (Network, Inbox, Outbox)>,
    /// What the states of all sessions take, in bytes.
    kept: usize,
}

/// Wrong codes since the window they are counted in opened.
struct Misses {
    since: Instant,
    count: usize,
}

struct Session {
    /// The six digits anyone joins with.
    code: String,
    /// The codes the session had before its host removed someone, oldest first. Only a member
    /// whose connection dropped comes back with one.
    retired: Vec<Retired>,
    provider: String,
    /// What the session asks of every member by now. It starts empty and only grows, as a
    /// member joining on another provider makes [`CROSS_PROVIDER`] a condition of the session:
    /// the members already in it have played songs of several providers, so one that cannot
    /// must not come in after them.
    needs: Vec<String>,
    /// The members in the order they came. The host is always among them unless it is empty.
    members: Vec<Seat>,
    /// The members whose connection dropped and who may come back.
    absent: Vec<Absent>,
    state: Option<Encoded>,
    /// Whether `state` has a track, without which Sonora takes a session for a silent one.
    sounding: bool,
    /// When the last member left, while nobody is in the session.
    emptied: Option<Instant>,
    /// Since when no more than one person has been in the session. Somebody alone whose connection
    /// drops and comes back has been alone all along.
    alone: Option<Instant>,
    /// The address that started the session, which counts against its `HOSTED`.
    origin: IpAddr,
}

/// A code from before the host removed someone.
struct Retired {
    code: String,
    since: Instant,
    /// Where the people came from who were removed since. They know the code, and could give any
    /// name with it.
    removed: Vec<Network>,
}

struct Seat {
    id: String,
    /// The name the others see, told apart from every other one in the session.
    name: String,
    who: Person,
    image: Option<String>,
    provider: Option<String>,
    /// What this member's app said it can do, which decides what the session may ask of
    /// everyone once a later member needs it.
    features: Vec<String>,
    host: bool,
    /// Until when a state from this member is only its answer to being told the session anew.
    settling: Option<Instant>,
    outbox: Outbox,
}

/// Who a member is to a server that knows no accounts.
#[derive(Clone, Serialize, Deserialize)]
struct Person {
    name: String,
    from: IpAddr,
    /// The secret their app sent, which proves who they are.
    token: Option<String>,
}

impl Person {
    /// Whether `other` is the same person. An app that sends no token is only known by the name
    /// it gives and the address it comes from, which others in the same house can use as well. So
    /// that is enough to come back to a session, and never to be its host again.
    fn is(&self, other: &Self) -> bool {
        match (&self.token, &other.token) {
            (Some(token), Some(other)) => token == other,
            (None, None) => {
                self.name == other.name && Network::of(self.from).eq(Network::of(other.from))
            }
            _ => false,
        }
    }
}

/// A member whose connection dropped.
struct Absent {
    who: Person,
    /// Whether they hosted the session and can prove it, so that they do again when they are back
    /// in time.
    hosted: bool,
    since: Instant,
}

impl Absent {
    /// Whether they host the session again if they are back now.
    fn awaited(&self) -> bool {
        self.hosted && self.since.elapsed() < GRACE
    }
}

impl Seat {
    /// Whether this member's app listed `feature`.
    fn can(&self, feature: &str) -> bool {
        self.features.iter().any(|listed| listed == feature)
    }
}

/// Every session as it is kept while the server restarts. No connection survives that, so each member
/// is kept as one whose connection dropped at that moment.
#[derive(Serialize, Deserialize)]
pub struct Saved {
    /// The server's clock when they were saved, in milliseconds.
    at: u64,
    next: u64,
    sessions: Vec<SavedSession>,
}

impl Saved {
    /// How many sessions there are.
    pub fn len(&self) -> usize {
        self.sessions.len()
    }
}

/// A [`Session`], with how long ago everything was, since an [`Instant`] means nothing to another
/// process.
#[derive(Serialize, Deserialize)]
struct SavedSession {
    number: u64,
    code: String,
    retired: Vec<SavedRetired>,
    provider: String,
    needs: Vec<String>,
    absent: Vec<SavedAbsent>,
    state: Option<Encoded>,
    sounding: bool,
    emptied: Duration,
    /// `None` when several people were in the session.
    alone: Option<Duration>,
    origin: IpAddr,
}

#[derive(Serialize, Deserialize)]
struct SavedRetired {
    code: String,
    since: Duration,
    removed: Vec<Network>,
}

#[derive(Serialize, Deserialize)]
struct SavedAbsent {
    who: Person,
    hosted: bool,
    since: Duration,
}

/// The session and member a connection stands for, which it hands back on every later request.
#[derive(Clone, Debug)]
pub struct Place {
    session: u64,
    member: String,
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
    /// The secret their app is known by when it comes back.
    pub token: Option<String>,
    /// The seat their app last had in the session, when it only wants that one back.
    pub was: Option<String>,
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
            kept: KEPT,
            waiting: WAITING,
            total: Arc::default(),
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
        let mut inner = self.lock();
        if inner.sessions.len() >= MAX_SESSIONS || inner.kept >= self.kept {
            return Err(Reason::Busy);
        }
        let hosted = |network: Network| {
            inner
                .sessions
                .values()
                .filter(|session| Network::of(session.origin).any(|origin| origin == network))
                .count()
        };
        if Network::of(from).any(|network| hosted(network) >= network.allowed(HOSTED)) {
            return Err(Reason::TooMany);
        }
        let number = inner.number();
        let code = inner.new_code(number).ok_or(Reason::Busy)?;
        let member = inner.member_id();
        let session = Session {
            code,
            retired: Vec::new(),
            provider,
            needs: Vec::new(),
            members: vec![Seat {
                id: member.clone(),
                who: Person {
                    name: newcomer.name.clone(),
                    from,
                    token: newcomer.token,
                },
                name: newcomer.name,
                image: newcomer.image,
                provider: newcomer.provider,
                features: newcomer.features,
                host: true,
                settling: None,
                outbox,
            }],
            absent: Vec::new(),
            state: None,
            sounding: false,
            emptied: None,
            alone: Some(Instant::now()),
            origin: from,
        };
        session.welcome(&member);
        tracing::info!(provider = %session.provider, "session {number} created");
        inner.sessions.insert(number, session);
        Ok(Place {
            session: number,
            member,
        })
    }

    /// Adds the sender to the session `code` names, on its own provider where the session can
    /// take one more, and on the session's where it cannot. The first to come back to a session
    /// that emptied becomes its host, unless the host does within [`GRACE`]. Somebody whose token
    /// already has a seat takes that one over, name and host included, and its old connection is
    /// told [`Reason::Moved`]. Every refusal counts as a wrong code, since it tells a code that
    /// leads somewhere from one that does not, except the one that takes a token of the session.
    pub fn join(
        &self,
        code: &str,
        newcomer: Newcomer,
        from: IpAddr,
        outbox: Outbox,
    ) -> Result<Place, Refusal> {
        let mut inner = self.lock();
        if inner.guessing(from) {
            return Err((Reason::RateLimited, None));
        }
        let joined = inner.join(code, newcomer, from, outbox);
        if matches!(&joined, Err((reason, _)) if !matches!(reason, Reason::Moved)) {
            inner.miss(from);
        }
        joined
    }

    /// Takes what plays on the member at `place` as the session's and tells every member, the
    /// sender included, so all of them see the states in one order. A state too large to reach a
    /// newcomer, or for the room that is left, is turned down, and the session keeps the one it
    /// has.
    pub fn share(&self, place: &Place, mut state: Playback, seq: u64) -> Result<(), Reason> {
        state.at = now();
        let sounding = state.track.is_some();
        // whatever takes long is done before the lock
        let state = Encoded::new(&state).map_err(|_| Reason::Invalid)?;
        let size = state.size();
        let told = |state: &Encoded| {
            encode(&Reply::State {
                state: state.clone(),
                by: place.member.clone(),
                seq,
            })
        };
        let text = told(&state).ok_or(Reason::Invalid)?;
        // a newer state of the same member says all an older one did, its number included
        let subject: Arc<str> = place.member.as_str().into();
        let mut inner = self.lock();
        let Inner { sessions, kept, .. } = &mut *inner;
        let Some(session) = sessions.get_mut(&place.session) else {
            return Ok(());
        };
        let Some(seat) = session.seat_mut(&place.member) else {
            return Ok(());
        };
        let settling = seat
            .settling
            .take()
            .is_some_and(|until| Instant::now() < until);
        let old = session.state.as_ref().map_or(0, Encoded::size);
        let grown = size > old.max(self.kept / MAX_SESSIONS) && *kept - old + size > self.kept;
        let refused = size > MAX_STATE || grown;
        if settling || refused {
            // the sender still hears its own number back, without which it would pass over
            // what the others share
            let kept = match &session.state {
                Some(kept) => told(kept),
                None => Encoded::new(&Playback::default())
                    .ok()
                    .and_then(|silent| told(&silent)),
            };
            if let (Some(text), Some(seat)) = (kept, session.seat(&place.member)) {
                seat.outbox.update(text, subject);
            }
            return match refused {
                true => Err(Reason::Invalid),
                false => Ok(()),
            };
        }
        *kept = *kept - old + size;
        session.state = Some(state);
        session.sounding = sounding;
        for seat in &session.members {
            seat.outbox.update(text.clone(), subject.clone());
        }
        Ok(())
    }

    /// Takes the member at `place` out of its session. A host leaving on purpose ends the
    /// session for everyone. A host whose connection dropped is stood in for by whoever came
    /// next. They host the session for good, unless the host's app sent a token and brings it back
    /// within [`GRACE`].
    pub fn leave(&self, place: &Place, deliberate: bool) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.session) else {
            return;
        };
        let Some(at) = session
            .members
            .iter()
            .position(|seat| seat.id == place.member)
        else {
            return;
        };
        let hosted = session.hosts(&place.member);
        let seat = session.members.remove(at);
        session.note_alone();
        if hosted && deliberate {
            for seat in &session.members {
                seat.outbox.send(&Reply::Ended);
            }
            inner.close(place.session);
            tracing::info!("session {} ended by its host", place.session);
            return;
        }
        // a client without a token may be back on a new connection before its old one is known to
        // be gone
        let back = session.members.iter().any(|other| other.who.is(&seat.who));
        if !deliberate && !back {
            let proven = seat.who.token.is_some();
            session.remember(seat.who, hosted && proven);
        }
        if session.members.is_empty() {
            session.emptied = Some(Instant::now());
            tracing::info!("session {} emptied", place.session);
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
        let Some(session) = inner.sessions.get_mut(&place.session) else {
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
                place.session,
                session.provider
            );
            return;
        }
        if elsewhere && !session.asks(CROSS_PROVIDER) {
            session.needs.push(CROSS_PROVIDER.to_owned());
            tracing::info!("session {} now spans several providers", place.session);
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
    /// The session gets a new code, since the one they know would let them back in, and the
    /// others are told the session anew to learn it. Nobody from where they came from gets in
    /// with an old code any more, since they could come as somebody else from there. A request
    /// from anyone else, or about the host itself, changes nothing.
    pub fn kick(&self, place: &Place, member: &str) {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(&place.session) else {
            return;
        };
        if !session.hosts(&place.member) || member == place.member {
            return;
        }
        let Some(at) = session.members.iter().position(|seat| seat.id == member) else {
            return;
        };
        let seat = session.members.remove(at);
        session.note_alone();
        seat.outbox.send(&Reply::Kicked);
        let code = inner.new_code(place.session);
        let Inner {
            sessions, codes, ..
        } = &mut *inner;
        let session = sessions
            .get_mut(&place.session)
            .expect("found above under the same lock");
        if let Some(code) = code {
            if session.retired.len() >= RETIRED {
                codes.remove(&session.retired.remove(0).code);
            }
            session.retired.push(Retired {
                code: std::mem::replace(&mut session.code, code),
                since: Instant::now(),
                removed: Vec::new(),
            });
        }
        let network = Network::whole(seat.who.from);
        for retired in &mut session.retired {
            if !retired.removed.contains(&network) {
                retired.removed.push(network);
            }
        }
        // told of a session in which nothing plays, an app shares what it plays itself. Only the
        // host's word counts then, so removing someone starts nobody else's music
        if !session.sounding {
            let until = Instant::now() + SETTLE;
            for seat in session.members.iter_mut().filter(|seat| !seat.host) {
                seat.settling = Some(until);
            }
        }
        for seat in &session.members {
            session.welcome(&seat.id);
        }
        tracing::info!(
            members = session.members.len(),
            "session {} lost a member to its host",
            place.session
        );
    }

    /// Lets one more connection in from `from`, unless the server is full or a network it comes
    /// from holds as many open as it may. The connection counts until the admission is dropped.
    pub fn admit(self: &Arc<Self>, from: IpAddr) -> Result<Admission, Turned> {
        let mut inner = self.lock();
        if inner.open.len() >= self.capacity {
            return Err(Turned::Full);
        }
        let full = |network: Network| {
            inner
                .connections
                .get(&network)
                .is_some_and(|open| *open >= network.allowed(CONNECTIONS))
        };
        if Network::of(from).any(full) {
            return Err(Turned::Address);
        }
        for network in Network::of(from) {
            *inner.connections.entry(network).or_default() += 1;
        }
        let number = inner.number();
        let inbox = Inbox::counted(self.total.clone());
        let outbox = Outbox::counted(self.total.clone());
        inner.open.insert(
            number,
            (Network::whole(from), inbox.clone(), outbox.clone()),
        );
        Ok(Admission {
            hub: self.clone(),
            number,
            from,
            inbox,
            outbox,
        })
    }

    /// Hangs up on clients while more waits for all of them together than the server holds. Whoever
    /// leaves the most waiting over all their connections loses the fullest one first, so nobody
    /// is cut off to make room for somebody who takes more. Costs next to nothing while there is
    /// room.
    pub fn relieve(&self) {
        if self.total.load(Relaxed) <= self.waiting {
            return;
        }
        let inner = self.lock();
        let mut left = self.total.load(Relaxed);
        // somebody else may have made room meanwhile
        if left <= self.waiting {
            return;
        }
        let mut parties: HashMap<Network, (usize, Vec<(usize, u64)>)> = HashMap::new();
        for (number, (network, inbox, outbox)) in &inner.open {
            let size = inbox.size() + outbox.size();
            if size > 0 {
                let (total, connections) = parties.entry(*network).or_default();
                *total += size;
                connections.push((size, *number));
            }
        }
        let mut parties: BinaryHeap<_> = parties
            .into_values()
            .map(|(total, mut connections)| {
                connections.sort_unstable();
                (total, connections)
            })
            .collect();
        let mut closed = 0;
        while left > self.waiting / 4 * 3
            && let Some((total, mut connections)) = parties.pop()
        {
            let Some((size, number)) = connections.pop() else {
                continue;
            };
            let (_, inbox, outbox) = &inner.open[&number];
            inbox.give_up();
            outbox.give_up();
            closed += 1;
            left = left.saturating_sub(size);
            parties.push((total - size, connections));
        }
        tracing::warn!("too much waits to be sent or read, hung up on {closed} clients");
    }

    /// Every session as the next run of the server needs it to let the members back in.
    pub fn save(&self) -> Saved {
        let inner = self.lock();
        Saved {
            at: now(),
            next: inner.next,
            sessions: inner
                .sessions
                .iter()
                .map(|(number, session)| session.save(*number))
                .collect(),
        }
    }

    /// Takes the sessions of the last run up again and returns how many there are. Their members have
    /// as long to come back as after any other dropped connection. Sessions saved longer ago than
    /// that are left out.
    pub fn restore(&self, saved: Saved) -> usize {
        let down = Duration::from_millis(now().saturating_sub(saved.at));
        if down >= LINGER {
            return 0;
        }
        let mut inner = self.lock();
        inner.next = inner.next.max(saved.next);
        let restored = saved.sessions.len();
        for saved in saved.sessions {
            let number = saved.number;
            let session = Session::restore(saved, down);
            inner.kept += session.state.as_ref().map_or(0, Encoded::size);
            inner.codes.insert(session.code.clone(), number);
            for retired in &session.retired {
                inner.codes.insert(retired.code.clone(), number);
            }
            inner.sessions.insert(number, session);
        }
        restored
    }

    /// Ends sessions one person has been alone in for [`ALONE`], and forgets sessions nobody came
    /// back to, codes out of use and misses old enough not to count.
    pub fn sweep(&self) {
        let mut inner = self.lock();
        let lonely: Vec<u64> = inner
            .sessions
            .iter()
            .filter(|(_, session)| {
                !session.members.is_empty()
                    && session.alone.is_some_and(|alone| alone.elapsed() >= ALONE)
            })
            .map(|(number, _)| *number)
            .collect();
        for number in &lonely {
            for seat in &inner.sessions[number].members {
                seat.outbox.send(&Reply::Ended);
            }
            inner.close(*number);
            tracing::info!("session {number} ended, one person was alone in it");
        }
        let gone: Vec<u64> = inner
            .sessions
            .iter()
            .filter(|(_, session)| {
                session
                    .emptied
                    .is_some_and(|emptied| emptied.elapsed() >= LINGER)
            })
            .map(|(number, _)| *number)
            .collect();
        for number in &gone {
            inner.close(*number);
        }
        let Inner {
            sessions,
            codes,
            misses,
            ..
        } = &mut *inner;
        for session in sessions.values_mut() {
            session.retired.retain(|retired| {
                let kept = retired.since.elapsed() < LINGER;
                if !kept {
                    codes.remove(&retired.code);
                }
                kept
            });
        }
        misses.retain(|_, misses| misses.recent() > 0);
        if !gone.is_empty() {
            tracing::info!(
                live = sessions.len(),
                "{} empty sessions closed",
                gone.len()
            );
        }
    }

    /// How many people are in how many sessions. One everybody left does not count.
    pub fn load(&self) -> (usize, usize) {
        let inner = self.lock();
        let members = inner.sessions.values().map(|session| session.members.len());
        members
            .filter(|members| *members > 0)
            .fold((0, 0), |(people, sessions), members| {
                (people + members, sessions + 1)
            })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Default for Misses {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            count: 0,
        }
    }
}

impl Misses {
    /// How many there were within the window that is still open.
    fn recent(&self) -> usize {
        match self.since.elapsed() < MISS_WINDOW {
            true => self.count,
            false => 0,
        }
    }

    fn add(&mut self) {
        if self.since.elapsed() >= MISS_WINDOW {
            *self = Self::default();
        }
        self.count += 1;
    }
}

impl Inner {
    fn number(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    fn member_id(&mut self) -> String {
        format!("m{}", self.number())
    }

    /// Hands out a code nobody has yet and lets it lead to `session`, or `None` when hardly any
    /// is left.
    fn new_code(&mut self, session: u64) -> Option<String> {
        let code = (0..TRIES)
            .map(|_| format!("{:06}", rand::rng().random_range(0..CODES)))
            .find(|code| !self.codes.contains_key(code))?;
        self.codes.insert(code.clone(), session);
        Some(code)
    }

    /// Forgets the session and every code that leads to it.
    fn close(&mut self, number: u64) {
        if let Some(session) = self.sessions.remove(&number) {
            self.kept -= session.state.as_ref().map_or(0, Encoded::size);
            self.codes.remove(&session.code);
            for retired in &session.retired {
                self.codes.remove(&retired.code);
            }
        }
    }

    /// Whether so many codes from around `from` were wrong that it is only trying them out.
    fn guessing(&self, from: IpAddr) -> bool {
        let each = match self.missed.recent() > STRAIN {
            true => STRAINED_MISSES,
            false => MISSES,
        };
        Network::of(from).any(|network| {
            self.misses
                .get(&network)
                .is_some_and(|misses| misses.recent() >= network.allowed(each))
        })
    }

    fn miss(&mut self, from: IpAddr) {
        self.missed.add();
        for network in Network::of(from) {
            self.misses.entry(network).or_default().add();
        }
    }

    fn join(
        &mut self,
        code: &str,
        mut newcomer: Newcomer,
        from: IpAddr,
        outbox: Outbox,
    ) -> Result<Place, Refusal> {
        let who = Person {
            name: newcomer.name.clone(),
            from,
            token: newcomer.token.take(),
        };
        let member = self.member_id();
        let (number, session) = self
            .codes
            .get(code)
            .and_then(|number| Some((*number, self.sessions.get_mut(number)?)))
            .filter(|(_, session)| session.lets_in(code, &who))
            .ok_or((Reason::NotFound, None))?;
        let held = session.held_by(&who);
        if let (Some(at), Some(was)) = (held, &newcomer.was)
            && session.members[at].id != *was
        {
            return Err((Reason::Moved, None));
        }
        let awaited = session.awaits_host() && !session.hosted_by(&who);
        if held.is_none() && session.members.len() + usize::from(awaited) >= MAX_MEMBERS {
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
            && session
                .members
                .iter()
                .enumerate()
                .all(|(at, seat)| Some(at) == held || seat.can(CROSS_PROVIDER));
        if !on_its_own && !newcomer.has(&session.provider) {
            return Err((Reason::Provider, Some(session.provider.clone())));
        }
        if on_its_own && !session.asks(CROSS_PROVIDER) {
            session.needs.push(CROSS_PROVIDER.to_owned());
            tracing::info!("session {number} now spans several providers");
        }
        let hosts = session.hosted_by(&who);
        if let Some(at) = session.missing(&who) {
            session.absent.remove(at);
        }
        if hosts {
            for seat in &mut session.members {
                seat.host = false;
            }
        }
        let old = held.map(|at| session.members.remove(at));
        if let Some(old) = &old {
            old.outbox.send(&Reply::Error {
                reason: Reason::Moved,
                provider: None,
            });
        }
        let hosts = hosts || old.is_some_and(|old| old.host) || session.members.is_empty();
        let seat = Seat {
            id: member.clone(),
            name: session.distinct(&newcomer.name),
            who,
            image: newcomer.image,
            provider: newcomer.provider,
            features: newcomer.features,
            host: hosts,
            settling: None,
            outbox,
        };
        session
            .members
            .insert(held.unwrap_or(session.members.len()), seat);
        session.emptied = None;
        session.note_alone();
        session.welcome(&member);
        session.announce_members(Some(&member));
        tracing::info!(members = session.members.len(), "session {number} joined");
        Ok(Place {
            session: number,
            member,
        })
    }
}

impl Session {
    /// The session with every member gone the way [`Hub::leave`] would leave it.
    fn save(&self, number: u64) -> SavedSession {
        let here = |who: &Person| self.members.iter().any(|seat| seat.who.is(who));
        let mut absent: Vec<SavedAbsent> = self
            .absent
            .iter()
            .filter(|absent| !here(&absent.who))
            .map(|absent| SavedAbsent {
                who: absent.who.clone(),
                hosted: absent.hosted,
                since: absent.since.elapsed(),
            })
            .collect();
        let gone = absent.len();
        for seat in &self.members {
            let hosted = self.hosts(&seat.id) && seat.who.token.is_some();
            // somebody back on a new connection may still count on the old one as well
            match absent[gone..]
                .iter_mut()
                .find(|known| known.who.is(&seat.who))
            {
                Some(known) => known.hosted |= hosted,
                None => absent.push(SavedAbsent {
                    who: seat.who.clone(),
                    hosted,
                    since: Duration::ZERO,
                }),
            }
        }
        SavedSession {
            number,
            code: self.code.clone(),
            retired: self
                .retired
                .iter()
                .map(|retired| SavedRetired {
                    code: retired.code.clone(),
                    since: retired.since.elapsed(),
                    removed: retired.removed.clone(),
                })
                .collect(),
            provider: self.provider.clone(),
            needs: self.needs.clone(),
            absent,
            state: self.state.clone(),
            sounding: self.sounding,
            emptied: self
                .emptied
                .map_or(Duration::ZERO, |emptied| emptied.elapsed()),
            alone: self.alone.map(|alone| alone.elapsed()),
            origin: self.origin,
        }
    }

    /// The session as it was `down` ago. Only the time somebody has been alone goes on while the
    /// server is down, since nobody could come back meanwhile.
    fn restore(saved: SavedSession, down: Duration) -> Self {
        Self {
            code: saved.code,
            retired: saved
                .retired
                .into_iter()
                .map(|retired| Retired {
                    code: retired.code,
                    since: ago(retired.since),
                    removed: retired.removed,
                })
                .collect(),
            provider: saved.provider,
            needs: saved.needs,
            members: Vec::new(),
            absent: saved
                .absent
                .into_iter()
                .map(|absent| Absent {
                    who: absent.who,
                    hosted: absent.hosted,
                    since: ago(absent.since),
                })
                .collect(),
            state: saved.state,
            sounding: saved.sounding,
            emptied: Some(ago(saved.emptied)),
            alone: Some(ago(saved
                .alone
                .map_or(Duration::ZERO, |alone| alone + down))),
            origin: saved.origin,
        }
    }

    /// Notes since when nobody has company in the session, after somebody came or went.
    fn note_alone(&mut self) {
        match self.members.len() {
            0 | 1 => _ = self.alone.get_or_insert_with(Instant::now),
            _ => self.alone = None,
        }
    }

    /// Whether the session asks `feature` of every member.
    fn asks(&self, feature: &str) -> bool {
        self.needs.iter().any(|asked| asked == feature)
    }

    fn seat(&self, member: &str) -> Option<&Seat> {
        self.members.iter().find(|seat| seat.id == member)
    }

    /// Where the seat of `who` is, when their token shows that one of the members is them. Two
    /// people in one house may give the same name, so without a token nobody holds a seat.
    fn held_by(&self, who: &Person) -> Option<usize> {
        who.token.as_ref()?;
        self.members.iter().position(|seat| seat.who.is(who))
    }

    fn seat_mut(&mut self, member: &str) -> Option<&mut Seat> {
        self.members.iter_mut().find(|seat| seat.id == member)
    }

    /// Whether `member` hosts the session rather than standing in for a host who may be back any
    /// moment. Whoever stands in moves the session on like a host, but neither ends it nor
    /// removes anybody.
    fn hosts(&self, member: &str) -> bool {
        self.seat(member).is_some_and(|seat| seat.host) && !self.awaits_host()
    }

    /// Whether the connection of the host dropped so lately that they still host once they are
    /// back. Their seat is kept free until then.
    fn awaits_host(&self) -> bool {
        self.absent.iter().any(Absent::awaited)
    }

    /// Whether `who` is the host whose connection dropped, back in time.
    fn hosted_by(&self, who: &Person) -> bool {
        self.missing(who)
            .is_some_and(|at| self.absent[at].awaited())
    }

    /// Whether `who` gets in with `code`. One from before somebody was removed is good for a member
    /// who was not told the new one: their connection dropped, whether the server knows it
    /// already or still counts the old one.
    fn lets_in(&self, code: &str, who: &Person) -> bool {
        let network = Network::whole(who.from);
        let known =
            || self.missing(who).is_some() || self.members.iter().any(|seat| seat.who.is(who));
        let good = |retired: &Retired| retired.code == code && !retired.removed.contains(&network);
        self.code == code || (self.retired.iter().any(good) && known())
    }

    /// Where among the absent `who` is, if they may still come back.
    fn missing(&self, who: &Person) -> Option<usize> {
        self.absent
            .iter()
            .position(|absent| absent.who.is(who) && absent.since.elapsed() < LINGER)
    }

    /// Keeps in mind that the connection of `who` dropped.
    fn remember(&mut self, who: Person, hosted: bool) {
        self.absent.retain(|absent| {
            absent.since.elapsed() < LINGER && (absent.hosted || !absent.who.is(&who))
        });
        // people coming and going must not push out the host
        if self.absent.len() >= MAX_MEMBERS
            && let Some(at) = self.absent.iter().position(|absent| !absent.hosted)
        {
            self.absent.remove(at);
        }
        self.absent.push(Absent {
            who,
            hosted,
            since: Instant::now(),
        });
    }

    /// `name` as the others see it, with a number behind it where somebody goes by it already.
    fn distinct(&self, name: &str) -> String {
        let taken = |name: &str| {
            self.members
                .iter()
                .any(|seat| clean::alike(&seat.name, name))
        };
        let mut shown = name.to_owned();
        let mut number = 2;
        while taken(&shown) {
            shown = format!("{name} ({number})");
            number += 1;
        }
        shown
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

    /// Tells `member` everything about the session.
    fn welcome(&self, member: &str) {
        let reply = Reply::Joined {
            code: self.code.clone(),
            provider: self.provider.clone(),
            needs: self.needs.clone(),
            you: member.to_owned(),
            members: self.members(),
            state: self.state.clone(),
            now: now(),
        };
        if let Some(seat) = self.seat(member) {
            seat.outbox.send(&reply);
        }
    }

    /// Tells everyone but `except` who is in the session and what it asks of them.
    fn announce_members(&self, except: Option<&str>) {
        let reply = Reply::Members {
            members: self.members(),
            needs: self.needs.clone(),
        };
        let Some(text) = encode(&reply) else {
            return;
        };
        let subject: Arc<str> = "members".into();
        for seat in &self.members {
            if Some(seat.id.as_str()) != except {
                seat.outbox.update(text.clone(), subject.clone());
            }
        }
    }
}

impl Outbox {
    /// Leaves one reply for the connection.
    pub fn send(&self, reply: &Reply) {
        if let Some(text) = encode(reply) {
            self.deliver(text);
        }
    }
}

/// The moment `age` ago, or now when the machine started later than that.
fn ago(age: Duration) -> Instant {
    let now = Instant::now();
    now.checked_sub(age).unwrap_or(now)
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

/// One open connection, counted against its address until it is dropped.
pub struct Admission {
    hub: Arc<Hub>,
    number: u64,
    from: IpAddr,
    /// What the connection has sent of a message that is not complete yet.
    pub inbox: Inbox,
    /// Where the replies for the connection go.
    pub outbox: Outbox,
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut inner = self.hub.lock();
        inner.open.remove(&self.number);
        for network in Network::of(self.from) {
            if let Some(open) = inner.connections.get_mut(&network) {
                *open = open.saturating_sub(1);
                if *open == 0 {
                    inner.connections.remove(&network);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn hub() -> Arc<Hub> {
        Arc::new(Hub::new(16))
    }

    fn outbox() -> Outbox {
        Outbox::default()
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
            token: None,
            was: None,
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
        .expect("the session opens");
        code(hub)
    }

    /// The code of the one session there is.
    fn code(hub: &Arc<Hub>) -> String {
        let inner = hub.lock();
        inner.sessions.values().next().unwrap().code.clone()
    }

    /// Changes the one session there is.
    fn with<T>(hub: &Arc<Hub>, change: impl FnOnce(&mut Session) -> T) -> T {
        change(hub.lock().sessions.values_mut().next().unwrap())
    }

    /// What the session asks of its members.
    fn needs(hub: &Arc<Hub>) -> Vec<String> {
        with(hub, |session| session.needs.clone())
    }

    /// Which provider each member listens on, in the order they came.
    fn listening(hub: &Arc<Hub>) -> Vec<Option<String>> {
        with(hub, |session| {
            let seats = session.members.iter();
            seats.map(|seat| seat.provider.clone()).collect()
        })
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
        assert_eq!(needs(&hub), Vec::<String>::new());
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
        assert_eq!(needs(&hub), vec![CROSS_PROVIDER.to_owned()]);
        assert_eq!(
            listening(&hub),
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
        assert_eq!(needs(&hub), Vec::<String>::new());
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
        assert_eq!(needs(&hub), vec![CROSS_PROVIDER.to_owned()]);
        assert_eq!(
            listening(&hub),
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
        assert_eq!(needs(&hub), Vec::<String>::new());
        assert_eq!(
            listening(&hub),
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

    /// Someone in the one session there is, with everything they are told.
    struct Guest {
        place: Place,
        outbox: Outbox,
    }

    impl Guest {
        fn named(name: &str) -> Newcomer {
            Newcomer {
                name: name.to_owned(),
                ..newcomer("spotify", &["spotify"], true)
            }
        }

        /// Someone whose app sends a token, which is made of the first letter of `name`.
        fn proven(name: &str) -> Newcomer {
            Newcomer {
                token: clean::token(Some(name[..1].repeat(32))),
                ..Self::named(name)
            }
        }

        fn hosting(hub: &Arc<Hub>, name: &str, from: &str) -> Self {
            Self::opening(hub, Self::named(name), from)
        }

        fn opening(hub: &Arc<Hub>, newcomer: Newcomer, from: &str) -> Self {
            let outbox = Outbox::default();
            let from = from.parse().unwrap();
            let place = hub.create(newcomer, "spotify".to_owned(), from, outbox.clone());
            Self {
                place: place.expect("the session opens"),
                outbox,
            }
        }

        fn joining(hub: &Arc<Hub>, code: &str, name: &str, from: &str) -> Result<Self, Reason> {
            Self::coming(hub, code, Self::named(name), from)
        }

        fn coming(
            hub: &Arc<Hub>,
            code: &str,
            newcomer: Newcomer,
            from: &str,
        ) -> Result<Self, Reason> {
            let outbox = Outbox::default();
            let place = hub.join(code, newcomer, from.parse().unwrap(), outbox.clone());
            let place = place.map_err(|(reason, _)| reason)?;
            Ok(Self { place, outbox })
        }

        /// The last thing they were told of the kind `kind`.
        fn last(&mut self, kind: &str) -> Value {
            let heard = self.outbox.heard().into_iter().rev();
            let mut heard = heard.filter(|reply| reply["type"] == kind);
            heard.next().unwrap_or_default()
        }
    }

    const ANNA: &str = "203.0.113.1";
    const BEN: &str = "203.0.113.2";
    const CARL: &str = "203.0.113.3";

    fn hosts(hub: &Arc<Hub>) -> Vec<String> {
        with(hub, |session| {
            let hosts = session.members.iter().filter(|seat| seat.host);
            hosts.map(|seat| seat.name.clone()).collect()
        })
    }

    fn playing(id: &str) -> Playback {
        serde_json::from_value(json!({ "track": { "id": id }, "playing": true, "position": 0 }))
            .unwrap()
    }

    #[test]
    fn a_host_who_comes_back_in_time_still_hosts() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        let carl = Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
        hub.leave(&anna.place, false);
        // someone has to move the session on meanwhile, but not to end it or remove anybody
        assert_eq!(hosts(&hub), ["Ben"]);
        hub.kick(&ben.place, &carl.place.member);
        assert_eq!(with(&hub, |session| session.members.len()), 2);
        hub.leave(&ben.place, true);
        assert_eq!(hosts(&hub), ["Carl"]);
        // the name and the address are not enough, and with the token they do not matter
        Guest::joining(&hub, &code(&hub), "Anna", ANNA).unwrap();
        assert_eq!(hosts(&hub), ["Carl"]);
        Guest::coming(&hub, &code(&hub), Guest::proven("Anna K"), BEN).unwrap();
        assert_eq!(hosts(&hub), ["Anna K"]);
    }

    /// An app without a token cannot be told from another one in the same house that gives the
    /// same name, whether that was there before or came after.
    #[test]
    fn nobody_takes_the_hosts_seat_by_their_name() {
        for before in [true, false] {
            let hub = hub();
            let anna = Guest::hosting(&hub, "Anna", ANNA);
            let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
            let namesake = || Guest::joining(&hub, &code(&hub), "Anna", ANNA).unwrap();
            let guest = before.then(namesake);
            hub.leave(&anna.place, false);
            let guest = guest.unwrap_or_else(namesake);
            assert_eq!(hosts(&hub), ["Ben"]);
            hub.kick(&guest.place, &ben.place.member);
            hub.leave(&guest.place, true);
            assert_eq!(with(&hub, |session| session.members.len()), 1);
            // whoever took over hosts for good
            Guest::joining(&hub, &code(&hub), "Anna", ANNA).unwrap();
            assert_eq!(hosts(&hub), ["Ben"]);
            hub.leave(&ben.place, true);
            assert!(hub.lock().sessions.is_empty());
        }
    }

    #[test]
    fn a_token_is_told_to_nobody() {
        let hub = hub();
        let mut anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let mut ben = Guest::coming(&hub, &code(&hub), Guest::proven("Ben"), BEN).unwrap();
        hub.kick(&anna.place, &ben.place.member);
        for guest in [&mut anna, &mut ben] {
            let heard = Value::from(guest.outbox.heard()).to_string();
            assert!(heard.contains("joined") && !heard.contains("AAAA") && !heard.contains("BBBB"));
        }
    }

    #[test]
    fn whoever_stood_in_hosts_once_the_host_stayed_away() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        hub.leave(&anna.place, false);
        with(&hub, |session| session.absent[0].since -= GRACE);
        let anna = Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), ANNA).unwrap();
        assert_eq!(hosts(&hub), ["Ben"]);
        hub.kick(&ben.place, &anna.place.member);
        assert_eq!(with(&hub, |session| session.members.len()), 1);
        hub.leave(&ben.place, true);
        assert!(hub.lock().sessions.is_empty() && hub.lock().codes.is_empty());
    }

    /// Without it somebody could fill the session while its host is gone and be its host a minute
    /// later.
    #[test]
    fn the_seat_of_a_host_who_may_be_back_stays_free() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        for _ in 1..MAX_MEMBERS {
            Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        }
        hub.leave(&anna.place, false);
        let refused = Guest::joining(&hub, &code(&hub), "Ben", BEN);
        assert!(matches!(refused, Err(Reason::Full)));
        let anna = Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), CARL).unwrap();
        assert_eq!(hosts(&hub), ["Anna"]);
        // once the host stayed away for good, it is a seat like any other
        hub.leave(&anna.place, false);
        with(&hub, |session| session.absent[0].since -= GRACE);
        Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
    }

    #[test]
    fn being_first_back_does_not_take_the_session_from_its_host() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        hub.leave(&anna.place, false);
        hub.leave(&ben.place, false);
        Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        assert_eq!(hosts(&hub), ["Ben"]);
        Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), ANNA).unwrap();
        assert_eq!(hosts(&hub), ["Anna"]);
    }

    /// A phone that changed networks is back before the server notices the old connection died.
    #[test]
    fn a_host_back_before_the_old_connection_ended_still_hosts() {
        let hub = hub();
        let old = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), CARL).unwrap();
        hub.leave(&old.place, false);
        assert_eq!(hosts(&hub), ["Anna"]);
        assert!(with(&hub, |session| session.absent.is_empty()));
    }

    /// One listener's devices pass the seat between them, and the others only see it change hands.
    #[test]
    fn another_device_with_the_token_takes_the_seat_over() {
        let hub = hub();
        let mut phone = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let mut ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        for _ in 2..MAX_MEMBERS {
            Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
        }
        let mut desk = Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), CARL).unwrap();
        assert_eq!(phone.last("error")["reason"], "moved");
        let told = &ben.last("members")["members"];
        assert_eq!(told.as_array().unwrap().len(), MAX_MEMBERS);
        assert_eq!(told[0]["id"], desk.place.member);
        assert_eq!(told[0]["name"], "Anna");
        assert_eq!(told[0]["host"], true);

        // the phone coming back for its old seat neither takes it nor counts as guessing
        let back = || Newcomer {
            was: Some(phone.place.member.clone()),
            ..Guest::proven("Anna")
        };
        for _ in 0..=MISSES {
            let refused = Guest::coming(&hub, &code(&hub), back(), ANNA);
            assert!(matches!(refused, Err(Reason::Moved)));
        }
        hub.leave(&phone.place, true);
        assert_eq!(with(&hub, |session| session.members.len()), MAX_MEMBERS);
        assert!(desk.last("error").is_null());

        // once the seat is free again, whichever device is back first has it
        hub.leave(&desk.place, false);
        Guest::coming(&hub, &code(&hub), back(), ANNA).unwrap();
        assert_eq!(hosts(&hub), ["Anna"]);
    }

    #[test]
    fn a_removed_member_cannot_come_back() {
        let hub = hub();
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        let mut ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        let mut carl = Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
        let dana = Guest::joining(&hub, &code(&hub), "Dana", "203.0.113.4").unwrap();
        hub.share(&anna.place, playing("a"), 1).unwrap();
        hub.leave(&dana.place, false);
        let old = code(&hub);
        hub.kick(&anna.place, &ben.place.member);
        let new = code(&hub);
        assert_ne!(old, new);
        assert_eq!(ben.last("kicked")["type"], "kicked");
        for guest in [&mut anna, &mut carl] {
            let told = guest.last("joined");
            assert_eq!(told["code"], new);
            assert_eq!(told["you"], guest.place.member);
            assert_eq!(told["members"].as_array().unwrap().len(), 2);
            assert_eq!(told["state"]["track"]["id"], "a");
        }
        for (name, from) in [("Ben", BEN), ("Someone", BEN), ("Ben", "203.0.113.9")] {
            let refused = Guest::joining(&hub, &old, name, from);
            assert!(matches!(refused, Err(Reason::NotFound)), "{name} {from}");
        }
        // whose connection had dropped knows the old code only, and is not shut out by it
        let mut dana = Guest::joining(&hub, &old, "Dana", "203.0.113.4").unwrap();
        assert_eq!(dana.last("joined")["code"], new);
        // the rest of the session carries on, whoever drops now included
        hub.share(&carl.place, playing("b"), 1).unwrap();
        assert_eq!(anna.last("state")["state"]["track"]["id"], "b");
        with(&hub, |session| session.retired[0].since -= LINGER);
        hub.sweep();
        assert_eq!(hub.lock().codes.keys().collect::<Vec<_>>(), [&new]);
    }

    /// Whoever expects to be removed can have joined and dropped under other names before.
    #[test]
    fn a_removed_member_cannot_come_back_as_somebody_else() {
        let hub = hub();
        let anna = Guest::hosting(&hub, "Anna", ANNA);
        let mut codes = Vec::new();
        for (spare, proven) in [("Bo", false), ("Cy", true), ("Di", false), ("Ed", true)] {
            codes.push(code(&hub));
            let guest = match proven {
                true => Guest::proven(spare),
                false => Guest::named(spare),
            };
            let gone = Guest::coming(&hub, &code(&hub), guest, "2001:db8:1:2::1").unwrap();
            hub.leave(&gone.place, false);
            let ben = Guest::joining(&hub, &code(&hub), "Ben", "2001:db8:1:1::1").unwrap();
            hub.kick(&anna.place, &ben.place.member);
        }
        for old in &codes {
            hub.lock().misses.clear();
            for spare in ["Bo", "Cy", "Di", "Ed", "Ben"] {
                for guest in [Guest::named(spare), Guest::proven(spare)] {
                    let back = Guest::coming(&hub, old, guest, "2001:db8:1:2::1");
                    assert!(matches!(back, Err(Reason::NotFound)), "{spare}");
                }
            }
        }
        assert_eq!(with(&hub, |session| session.members.len()), 1);
    }

    /// A phone that changed networks is back before the server notices the old connection died, and
    /// was never told the code that came meanwhile.
    #[test]
    fn a_member_whose_old_connection_still_counts_comes_back_with_the_old_code() {
        for (ben, from) in [(Guest::named("Ben"), BEN), (Guest::proven("Ben"), ANNA)] {
            let hub = hub();
            let anna = Guest::hosting(&hub, "Anna", ANNA);
            let again = Newcomer {
                name: ben.name.clone(),
                token: ben.token.clone(),
                ..Guest::named("")
            };
            Guest::coming(&hub, &code(&hub), ben, BEN).unwrap();
            let carl = Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
            let old = code(&hub);
            hub.kick(&anna.place, &carl.place.member);
            let mut ben = Guest::coming(&hub, &old, again, from).unwrap();
            assert_eq!(ben.last("joined")["code"], code(&hub));
            // it helps nobody else
            for (name, from) in [("Ben", CARL), ("Carl", CARL), ("Carl", BEN)] {
                let refused = Guest::joining(&hub, &old, name, from);
                assert!(matches!(refused, Err(Reason::NotFound)), "{name} {from}");
            }
        }
    }

    #[test]
    fn removing_many_people_holds_few_codes() {
        let hub = hub();
        let anna = Guest::hosting(&hub, "Anna", ANNA);
        let dana = Guest::joining(&hub, &code(&hub), "Dana", CARL).unwrap();
        hub.leave(&dana.place, false);
        let first = code(&hub);
        for _ in 0..1_000 {
            let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
            hub.kick(&anna.place, &ben.place.member);
        }
        assert_eq!(hub.lock().codes.len(), RETIRED + 1);
        assert!(Guest::joining(&hub, &first, "Dana", CARL).is_err());
        with(&hub, |session| {
            session.retired.iter_mut().for_each(|r| r.since -= LINGER)
        });
        hub.sweep();
        assert_eq!(hub.lock().codes.len(), 1);
    }

    #[test]
    fn a_server_out_of_codes_says_so() {
        let hub = hub();
        let anna = Guest::hosting(&hub, "Anna", ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        let old = code(&hub);
        for code in 0..CODES {
            let code = format!("{code:06}");
            hub.lock().codes.entry(code).or_insert(0);
        }
        let refused = hub.create(
            Guest::named("Carl"),
            "spotify".to_owned(),
            CARL.parse().unwrap(),
            outbox(),
        );
        assert!(matches!(refused, Err(Reason::Busy)));
        // a host can still remove somebody
        hub.kick(&anna.place, &ben.place.member);
        assert_eq!(with(&hub, |session| session.members.len()), 1);
        assert_eq!(code(&hub), old);
    }

    #[test]
    fn what_sessions_keep_is_bounded_and_common_queues_still_fit() {
        let state = |id: &str| Playback {
            at: now(),
            ..playing(id)
        };
        let common = Encoded::new(&state("a")).unwrap().size();
        let large = "b".repeat(400);
        let mut hub = Hub::new(16);
        hub.kept = common * MAX_SESSIONS;
        let hub = Arc::new(hub);
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        let mut ben = Guest::hosting(&hub, "Ben", BEN);
        hub.share(&anna.place, playing(&large), 1).unwrap();
        hub.lock().kept = hub.kept;
        assert!(matches!(
            hub.create(
                Guest::named("Carl"),
                "spotify".to_owned(),
                CARL.parse().unwrap(),
                outbox(),
            ),
            Err(Reason::Busy)
        ));
        // those who are there carry on, and take no more than they had or than anybody may
        hub.share(&anna.place, playing(&large), 2).unwrap();
        hub.share(&ben.place, playing("a"), 1).unwrap();
        assert!(hub.share(&ben.place, playing(&large), 2).is_err());
        let told = ben.last("state");
        assert_eq!(
            (&told["seq"], &told["state"]["track"]["id"]),
            (&json!(2), &json!("a"))
        );
        assert_eq!(anna.last("state")["seq"], 2);
        assert_eq!(hub.lock().kept, hub.kept + common);
        let kept = hub.lock().kept;
        hub.leave(&ben.place, true);
        assert_eq!(hub.lock().kept, kept - common);
    }

    /// Whoever leaves the most waiting makes room, however many connections it is spread over.
    #[test]
    fn whoever_leaves_the_most_waiting_is_hung_up_on_first() {
        let mut hub = Hub::new(1_000);
        hub.waiting = 100_000;
        let hub = Arc::new(hub);
        let connect = |from: &str, bytes: usize| {
            let admission = hub.admit(from.parse().unwrap()).ok().unwrap();
            admission.outbox.deliver("x".repeat(bytes).into());
            admission
        };
        // someone on a slow line has more waiting than any single one of the many
        let slow = connect(ANNA, 5_000);
        let same_house = connect("2001:db8:1:1::1", 10);
        let many: Vec<_> = (0..90)
            .map(|n| connect(&format!("2001:db8:1:{n:x}::1"), 990 + n))
            .collect();
        hub.relieve();
        assert!(many.iter().all(|one| one.outbox.size() > 0));
        let last = connect(BEN, 2_000);
        hub.relieve();
        for kept in [&slow, &same_house, &last] {
            assert!(kept.outbox.size() > 0);
        }
        let left = many.iter().filter(|one| one.outbox.size() > 0).count();
        assert!((60..75).contains(&left), "{left}");
        assert!(hub.total.load(Relaxed) <= 75_000);
        drop((slow, same_house, many, last));
        assert_eq!(hub.total.load(Relaxed), 0);
        assert!(hub.lock().open.is_empty());
    }

    /// Whoever leaves many messages unfinished makes room like somebody who reads nothing.
    #[test]
    fn unfinished_messages_are_hung_up_on_too() {
        let mut hub = Hub::new(1_000);
        hub.waiting = 100_000;
        let hub = Arc::new(hub);
        let connect = |from: &str, bytes: usize| {
            let admission = hub.admit(from.parse().unwrap()).ok().unwrap();
            admission.inbox.arrived(bytes);
            admission
        };
        let many: Vec<_> = (0..30).map(|_| connect(ANNA, 3_000)).collect();
        let (slow, last) = (connect(BEN, 9_000), connect(CARL, 3_000));
        hub.relieve();
        assert!(slow.inbox.size() > 0 && last.inbox.size() > 0);
        assert_eq!(many.iter().filter(|one| one.inbox.size() > 0).count(), 21);
        // whoever was hung up on counts no more, so nobody else has to go for them
        many.iter().for_each(|one| one.inbox.arrived(1_000));
        assert_eq!(hub.total.load(Relaxed), 96_000);
        drop((many, slow, last));
        assert_eq!(hub.total.load(Relaxed), 0);
    }

    /// Every app answers a session in which nothing plays with what it plays itself, which must
    /// not start anybody's music because someone was removed.
    #[test]
    fn removing_someone_from_a_silent_session_starts_no_music() {
        let hub = hub();
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        let mut ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        let carl = Guest::joining(&hub, &code(&hub), "Carl", CARL).unwrap();
        hub.share(&anna.place, Playback::default(), 1).unwrap();
        hub.kick(&anna.place, &carl.place.member);
        anna.outbox.heard();
        hub.share(&ben.place, playing("b"), 7).unwrap();
        assert!(anna.outbox.heard().is_empty());
        let told = ben.last("state");
        assert_eq!(
            (&told["by"], &told["seq"]),
            (&json!(ben.place.member), &json!(7))
        );
        assert_eq!(told["state"]["track"], Value::Null);
        // what Ben does after that counts again
        hub.share(&ben.place, playing("b"), 8).unwrap();
        assert_eq!(anna.last("state")["state"]["track"]["id"], "b");
    }

    #[test]
    fn a_state_too_large_to_hand_on_leaves_the_old_one() {
        let hub = hub();
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        hub.share(&anna.place, playing("a"), 1).unwrap();
        let track = json!({ "id": "b", "name": "é".repeat(1024), "artists": "é".repeat(1024),
            "album": "é".repeat(1024), "album_artist": "é".repeat(1024) });
        let large = json!({ "upcoming": vec![track; 100], "playing": true, "position": 0 });
        let large: Playback = serde_json::from_value(large).unwrap();
        assert!(Encoded::new(&large).unwrap().size() > MAX_STATE);
        assert!(hub.share(&anna.place, large, 2).is_err());
        // its app passes over what the others share until it hears its own number
        let told = anna.last("state");
        assert_eq!(
            (&told["seq"], &told["state"]["track"]["id"]),
            (&json!(2), &json!("a"))
        );
        let mut ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        assert_eq!(ben.last("joined")["state"]["track"]["id"], "a");
    }

    /// Sonora reads no message over 1 MiB, so the fullest session must stay below it.
    #[test]
    fn the_fullest_session_still_reaches_a_newcomer() {
        let hub = hub();
        let anna = Guest::hosting(&hub, "Anna", ANNA);
        let name = clean::name(&"𝄞\"".repeat(100));
        for number in 1..MAX_MEMBERS {
            let mut guest = Guest::named(&name);
            guest.image = clean::picture(Some(format!("https://i.scdn.co/{}", "a".repeat(2030))));
            guest.features = clean::features(vec!["a".repeat(64); 100]);
            assert!(guest.image.is_some() && guest.features.len() == 32);
            let from = format!("198.51.100.{number}").parse().unwrap();
            hub.join(&code(&hub), guest, from, outbox()).unwrap();
        }
        let state = Encoded::new(&Playback::default()).unwrap().size();
        with(&hub, |session| {
            let outbox = Outbox::default();
            session.members[0].outbox = outbox.clone();
            session.state = Some(Encoded::new(&Playback::default()).unwrap());
            session.welcome(&anna.place.member);
            let told = outbox.heard()[0].to_string().len();
            assert!(told - state + MAX_STATE < 1 << 20, "{told}");
        });
    }

    #[test]
    fn two_members_of_one_name_are_told_apart() {
        let hub = hub();
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        Guest::joining(&hub, &code(&hub), "anna", BEN).unwrap();
        Guest::joining(&hub, &code(&hub), "Anna", CARL).unwrap();
        let members = anna.last("members")["members"].clone();
        let names: Vec<_> = members
            .as_array()
            .unwrap()
            .iter()
            .map(|m| &m["name"])
            .collect();
        assert_eq!(names, ["Anna", "anna (2)", "Anna (3)"]);
    }

    /// How many wrong codes can be tried from the addresses `from` lists before each is turned
    /// away.
    fn tries(hub: &Arc<Hub>, from: impl Iterator<Item = String>) -> usize {
        from.take_while(|from| matches!(Guest::joining(hub, "", "A", from), Err(Reason::NotFound)))
            .count()
    }

    #[test]
    fn wrong_codes_count_for_every_network_around_an_address() {
        let hub = hub();
        let one = std::iter::repeat("2001:db8:1:1::1".to_owned());
        assert_eq!(tries(&hub, one), MISSES);
        // the rest of the same /48 has the allowance of a site between all of it
        let site = (2..1_000).map(|net| format!("2001:db8:1:{net:x}::1"));
        assert_eq!(tries(&hub, site), MISSES * SITE - MISSES);
        let elsewhere = std::iter::repeat("2001:db8:2:1::1".to_owned());
        assert_eq!(tries(&hub, elsewhere), MISSES);
        let mapped = std::iter::repeat("::ffff:203.0.113.1".to_owned());
        assert_eq!(tries(&hub, mapped), MISSES);
        // so does the /32 the sites are in, and while the server hears many, that is less
        let sites = (0..60_000).map(|n| format!("2001:db9:{:x}:{:x}::1", n / 8, n % 8));
        assert_eq!(tries(&hub, sites), STRAIN - (MISSES * (SITE + 2)) + 1);
        let next = std::iter::once("2001:dba::1".to_owned());
        assert_eq!(tries(&hub, next), 1);
    }

    #[test]
    fn a_right_code_that_is_refused_counts_as_a_wrong_one() {
        let hub = hub();
        let code = session(&hub, "spotify", false);
        let from = BEN.parse().unwrap();
        let refused = || hub.join(&code, newcomer("deezer", &["deezer"], true), from, outbox());
        for _ in 0..MISSES {
            assert!(matches!(refused(), Err((Reason::Provider, _))));
        }
        assert!(matches!(refused(), Err((Reason::RateLimited, _))));
    }

    #[test]
    fn many_wrong_codes_from_everywhere_leave_each_address_fewer() {
        let hub = hub();
        let code = session(&hub, "spotify", true);
        let everywhere = (0..=STRAIN).map(|n| format!("10.0.{}.{}", n / 256, n % 256));
        assert_eq!(tries(&hub, everywhere), STRAIN + 1);
        let one = std::iter::repeat(BEN.to_owned());
        assert_eq!(tries(&hub, one), STRAINED_MISSES);
        // nobody with the right code is held back by it
        assert!(Guest::joining(&hub, &code, "Carl", CARL).is_ok());
        hub.lock().missed.since -= MISS_WINDOW;
        assert_eq!(tries(&hub, std::iter::repeat(ANNA.to_owned())), MISSES);
    }

    #[test]
    fn a_site_holds_more_than_an_address_and_not_everything() {
        let hub = Arc::new(Hub::new(10_000));
        let admitted = |from: &mut dyn Iterator<Item = String>| {
            let from = from.map_while(|from| hub.admit(from.parse().unwrap()).ok());
            from.collect::<Vec<_>>()
        };
        let one = admitted(&mut std::iter::repeat("2001:db8:1:1::1".to_owned()));
        let site = &mut (0..5_000).map(|n| format!("2001:db8:1:{:x}::1", n % 1_000 + 2));
        let rest = admitted(site);
        assert_eq!(
            (one.len(), rest.len()),
            (CONNECTIONS, CONNECTIONS * (SITE - 1))
        );
        drop((one, rest));
        assert!(hub.lock().connections.is_empty());

        let mut opened = 0;
        for n in 0..1_000 {
            let from = format!("2001:db8:1:{n:x}::1").parse().unwrap();
            let newcomer = newcomer("spotify", &["spotify"], true);
            let provider = "spotify".to_owned();
            match hub.create(newcomer, provider, from, outbox()) {
                Ok(_) => opened += 1,
                Err(reason) => {
                    assert!(matches!(reason, Reason::TooMany));
                    break;
                }
            }
        }
        assert_eq!(opened, HOSTED * SITE);
    }

    #[test]
    fn a_provider_holds_more_than_a_site_and_not_everything() {
        let hub = Arc::new(Hub::new(10_000));
        let sites = (0..10_000).map(|n| format!("2001:db8:{n:x}::1"));
        let held: Vec<_> = sites
            .map_while(|from| hub.admit(from.parse().unwrap()).ok())
            .collect();
        assert_eq!(held.len(), CONNECTIONS * PROVIDER);
        assert!(hub.admit("2001:db9::1".parse().unwrap()).is_ok());
        assert!(hub.admit(BEN.parse().unwrap()).is_ok());
    }

    /// The hub the next run of the server has, after the sessions went through the file.
    fn restarted(hub: &Arc<Hub>) -> Arc<Hub> {
        let saved = serde_json::to_vec(&hub.save()).unwrap();
        let next = self::hub();
        next.restore(serde_json::from_slice(&saved).unwrap());
        next
    }

    #[test]
    fn a_session_outlives_a_restart() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        hub.share(&anna.place, playing("a"), 1).unwrap();
        let (old, kept) = (code(&hub), hub.lock().kept);

        let hub = restarted(&hub);
        assert_eq!(hub.load(), (0, 0));
        assert_eq!(hub.lock().kept, kept);
        let mut ben = Guest::joining(&hub, &old, "Ben", BEN).unwrap();
        assert_eq!(ben.last("joined")["state"]["track"]["id"], "a");
        let mut anna = Guest::coming(&hub, &old, Guest::proven("Anna"), CARL).unwrap();
        assert_eq!(hosts(&hub), ["Anna"]);
        assert_eq!(anna.last("joined")["members"].as_array().unwrap().len(), 2);
        assert!(with(&hub, |session| session.absent.is_empty()));
        hub.leave(&anna.place, true);
        assert!(hub.lock().codes.is_empty() && hub.lock().kept == 0);
    }

    #[test]
    fn a_session_nobody_comes_back_to_after_a_restart_is_forgotten() {
        let hub = hub();
        Guest::hosting(&hub, "Anna", ANNA);
        let hub = restarted(&hub);
        hub.sweep();
        assert_eq!(hub.lock().sessions.len(), 1);
        with(&hub, |session| session.emptied = Some(ago(LINGER)));
        hub.sweep();
        assert!(hub.lock().sessions.is_empty() && hub.lock().codes.is_empty());
    }

    #[test]
    fn sessions_saved_long_ago_stay_gone() {
        let old = hub();
        Guest::hosting(&old, "Anna", ANNA);
        let mut saved = old.save();
        saved.at -= LINGER.as_millis() as u64;
        let next = hub();
        assert_eq!(next.restore(saved), 0);
        assert!(next.lock().sessions.is_empty());
    }

    #[test]
    fn a_removed_member_stays_out_after_a_restart() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        let dana = Guest::joining(&hub, &code(&hub), "Dana", CARL).unwrap();
        hub.leave(&dana.place, false);
        let old = code(&hub);
        hub.kick(&anna.place, &ben.place.member);
        let hub = restarted(&hub);
        assert!(Guest::joining(&hub, &old, "Ben", BEN).is_err());
        assert!(Guest::joining(&hub, &old, "Dana", CARL).is_ok());
    }

    /// Whoever stood in for a host who stayed away keeps the seat, and a host counted twice is one.
    #[test]
    fn the_right_member_hosts_after_a_restart() {
        let hub = hub();
        let anna = Guest::opening(&hub, Guest::proven("Anna"), ANNA);
        Guest::coming(&hub, &code(&hub), Guest::proven("Ben"), BEN).unwrap();
        hub.leave(&anna.place, false);
        with(&hub, |session| session.absent[0].since -= GRACE);
        Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), ANNA).unwrap();
        Guest::coming(&hub, &code(&hub), Guest::proven("Ben"), CARL).unwrap();

        let hub = restarted(&hub);
        Guest::coming(&hub, &code(&hub), Guest::proven("Anna"), ANNA).unwrap();
        Guest::coming(&hub, &code(&hub), Guest::proven("Ben"), BEN).unwrap();
        assert_eq!(hosts(&hub), ["Ben"]);
        assert!(with(&hub, |session| session.absent.is_empty()));
    }

    #[test]
    fn a_session_with_one_person_ends_after_a_while() {
        let hub = hub();
        let mut anna = Guest::hosting(&hub, "Anna", ANNA);
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        assert!(with(&hub, |session| session.alone.is_none()));
        hub.leave(&ben.place, true);
        hub.sweep();
        assert_eq!(hub.lock().sessions.len(), 1);
        with(&hub, |session| session.alone = Some(ago(ALONE)));
        // company in time keeps it
        let ben = Guest::joining(&hub, &code(&hub), "Ben", BEN).unwrap();
        hub.sweep();
        assert_eq!(hub.lock().sessions.len(), 1);
        hub.leave(&ben.place, true);
        with(&hub, |session| session.alone = Some(ago(ALONE)));
        hub.sweep();
        assert_eq!(anna.last("ended")["type"], "ended");
        assert!(hub.lock().sessions.is_empty() && hub.lock().codes.is_empty());
        // its connection still thinks it is in the session
        hub.leave(&anna.place, false);
    }

    #[test]
    fn only_a_token_shows_that_two_connections_are_one_person() {
        for (guest, company) in [
            (Guest::proven as fn(&str) -> _, false),
            (Guest::named, true),
        ] {
            let hub = hub();
            let old = Guest::opening(&hub, guest("Anna"), ANNA);
            with(&hub, |session| session.alone = Some(ago(ALONE)));
            Guest::coming(&hub, &code(&hub), guest("Anna"), ANNA).unwrap();
            hub.leave(&old.place, false);
            hub.sweep();
            assert_eq!(hub.lock().sessions.is_empty(), !company);
        }
    }

    #[test]
    fn somebody_alone_stays_alone_while_the_server_is_down() {
        let old = hub();
        Guest::hosting(&old, "Anna", ANNA);
        let down = LINGER / 2;
        with(&old, |session| session.alone = Some(ago(ALONE - down)));
        let mut saved = old.save();
        saved.at -= down.as_millis() as u64;
        let next = hub();
        assert_eq!(next.restore(saved), 1);
        Guest::joining(&next, &code(&next), "Anna", ANNA).unwrap();
        next.sweep();
        assert!(next.lock().sessions.is_empty());
    }

    #[test]
    fn a_dropped_connection_or_a_restart_is_no_company() {
        let hub = hub();
        let anna = Guest::hosting(&hub, "Anna", ANNA);
        with(&hub, |session| session.alone = Some(ago(ALONE)));
        hub.leave(&anna.place, false);
        let hub = restarted(&hub);
        // while nobody is there it waits like any other session
        hub.sweep();
        assert_eq!(hub.lock().sessions.len(), 1);
        let mut anna = Guest::joining(&hub, &code(&hub), "Anna", ANNA).unwrap();
        hub.sweep();
        assert_eq!(anna.last("ended")["type"], "ended");
        assert!(hub.lock().sessions.is_empty());
    }
}
