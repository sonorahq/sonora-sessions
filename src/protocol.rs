//! The messages Sonora and the server trade over the WebSocket, one JSON object per text frame.
//! Every object carries its kind in `type`. Sonora keeps its own copy of these types, so a field
//! added here has to be optional or defaulted until every client knows it.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::de::{IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::clean;

/// The protocol a client speaks. A client sending another one is turned away with
/// `Reason::Version`.
pub const VERSION: u32 = 1;

/// The one feature the server acts on itself, since who may join is its own job: the client
/// finds a song shared from another service on its own one. Every other name a client lists is
/// passed between the members untouched, so a feature they have to agree on ships without the
/// server knowing of it.
pub const CROSS_PROVIDER: &str = "cross-provider";

/// How many upcoming tracks a shared state keeps. The rest are dropped.
pub const MAX_UPCOMING: usize = 100;
/// The longest title, artist or album kept, in characters. Classical titles and long lists of
/// artists stay far below it.
const TEXT: usize = 1024;
/// How many artists of one track are kept.
const ARTISTS: usize = 64;
/// The longest id of a track, album or artist, in bytes.
const ID: usize = 512;
/// The longest track or position kept, which is as much as Sonora takes.
const LONGEST: Duration = Duration::from_secs(24 * 60 * 60);
/// What Sonora puts before the id of a file on the listener's own disk, which means nothing to
/// anyone else and is never shared.
const LOCAL_PREFIX: &str = "local:";

/// What a client asks of the server.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    /// Opens a session for the provider `provider` and makes the sender its host.
    Create {
        version: u32,
        name: String,
        /// The address of the sender's picture, when the provider gave one.
        #[serde(default)]
        image: Option<String>,
        provider: String,
        /// What the sender's app can do, such as [`CROSS_PROVIDER`]. A session asks nothing of
        /// its members until one of them needs it, so this only says what the host could agree
        /// to.
        #[serde(default)]
        features: Vec<String>,
        /// A secret the sender made up, by which it is known when it joins again after its
        /// connection dropped. The server tells it to nobody. Older apps send none.
        #[serde(default)]
        token: Option<String>,
    },
    /// Joins the session `code` names. `providers` are the slugs the sender has an account for
    /// and `provider` the one it listens on. A sender listening on another provider than the
    /// session's joins on its own one when every member can match songs across providers, else
    /// it joins on the session's provider, and failing both it is turned away.
    Join {
        version: u32,
        code: String,
        name: String,
        #[serde(default)]
        image: Option<String>,
        providers: Vec<String>,
        /// The provider the sender listens on, which the others see beside its face.
        #[serde(default)]
        provider: Option<String>,
        /// What the sender's app can do, as in `Create`.
        #[serde(default)]
        features: Vec<String>,
        /// As in `Create`, and the same one whenever the sender comes back to the session. A
        /// sender whose token has a seat already takes it over.
        #[serde(default)]
        token: Option<String>,
        /// The member the sender was, when it only comes back after a dropped connection. It is
        /// turned away with [`Reason::Moved`] when another of the listener's devices has the seat
        /// by now.
        #[serde(default)]
        was: Option<String>,
    },
    /// What plays on the sender now. `seq` counts the sender's own states, and every member,
    /// the sender included, hears the state back in the order the server took it.
    State {
        state: Box<Playback>,
        #[serde(default)]
        seq: u64,
    },
    /// The sender listens on `provider` now, as after a switch in a `matching` session.
    Provider { provider: String },
    /// Leaves the session. The host leaving ends it for everyone.
    Leave,
    /// Removes the member `member` from the session. Only the host may.
    Kick { member: String },
    /// Asks for the server's clock, so the client can tell how far behind a state it hears is.
    Ping { t: u64 },
}

/// What the server tells a client.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Reply {
    /// The sender is in the session now. `state` is what plays there, if anything does, and
    /// `needs` what the session asks of every member by now.
    Joined {
        code: String,
        provider: String,
        needs: Vec<String>,
        you: String,
        members: Vec<Member>,
        state: Option<Encoded>,
        now: u64,
    },
    /// Who is in the session after someone came, went or took over as host, and what the session
    /// asks of them, since a member coming can add to it.
    Members {
        members: Vec<Member>,
        needs: Vec<String>,
    },
    /// What plays in the session now, as the member `by` set it in their state `seq`. The
    /// sender hears its own states back too, which tells it everything before them is older.
    State {
        state: Encoded,
        by: String,
        seq: u64,
    },
    /// The answer to `Request::Ping`, with the client's own clock reading echoed back.
    Pong { t: u64, now: u64 },
    /// The host ended the session.
    Ended,
    /// The host removed the receiver from the session.
    Kicked,
    /// What the server could not do.
    Error {
        reason: Reason,
        #[serde(skip_serializing_if = "Option::is_none")]
        provider: Option<String>,
    },
}

/// Why a request failed.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// No live session has that code.
    NotFound,
    /// The session plays from a provider the client has no account for.
    Provider,
    /// The session has as many members as it takes.
    Full,
    /// Too many codes were tried from one address.
    RateLimited,
    /// The server holds as many sessions as it takes.
    Busy,
    /// The sender's address already started as many live sessions as one may.
    TooMany,
    /// The client speaks another protocol version.
    Version,
    /// The session asks of its members something this client did not list among its features,
    /// as playing a session whose members listen on several providers.
    Unsupported,
    /// Another device with the client's token has its seat in the session now.
    Moved,
    /// The request made no sense in this state, as a state sent outside a session.
    Invalid,
}

/// A person in a session.
#[derive(Clone, Debug, Serialize)]
pub struct Member {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    pub host: bool,
    /// The provider they listen on, when their client said.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// What their app can do, so the others can tell whom the session could still take in.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
}

/// Playback as one member shares it. It is read into these types and nothing else, so whatever a
/// client sends beyond them never reaches the others.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(from = "Sent")]
pub struct Playback {
    /// The track playing, or `None` while the member plays nothing that can be shared.
    pub track: Option<Track>,
    /// What plays after it, in order.
    pub upcoming: Vec<Track>,
    /// Which of `upcoming` were queued by hand, by index.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub queued: Vec<usize>,
    pub playing: bool,
    /// Where the track was, in milliseconds, at `at`.
    pub position: u64,
    /// The server's clock in milliseconds when the state reached it.
    pub at: u64,
}

/// A [`Playback`] as it comes in, before what cannot be shared is left out.
#[derive(Deserialize)]
struct Sent {
    track: Option<Track>,
    #[serde(default, deserialize_with = "upcoming")]
    upcoming: Vec<Track>,
    #[serde(default, deserialize_with = "queued")]
    queued: HashSet<usize>,
    playing: bool,
    position: u64,
}

impl From<Sent> for Playback {
    fn from(sent: Sent) -> Self {
        // the hand-queued marks follow their tracks as others drop out
        let (upcoming, queued): (Vec<_>, Vec<_>) = sent
            .upcoming
            .into_iter()
            .enumerate()
            .filter(|(_, track)| track.shareable())
            .map(|(index, track)| (track, sent.queued.contains(&index)))
            .unzip();
        Self {
            track: sent.track.filter(Track::shareable),
            upcoming,
            queued: queued
                .into_iter()
                .enumerate()
                .filter_map(|(index, queued)| queued.then_some(index))
                .collect(),
            playing: sent.playing,
            position: sent.position.min(LONGEST.as_millis() as u64),
            at: 0,
        }
    }
}

/// A track as Sonora shares it: what lets the other members find it on their own provider and
/// show it. Anything else a client says about it is left out.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Track {
    /// The provider's own id. A track without one names nothing the others could play.
    #[serde(deserialize_with = "id")]
    pub id: Option<String>,
    #[serde(deserialize_with = "text")]
    name: String,
    playable: bool,
    #[serde(deserialize_with = "text")]
    artists: String,
    #[serde(deserialize_with = "artists")]
    artist_refs: Vec<Artist>,
    #[serde(deserialize_with = "text")]
    album: String,
    #[serde(deserialize_with = "text")]
    album_artist: String,
    #[serde(deserialize_with = "id")]
    album_id: Option<String>,
    #[serde(deserialize_with = "cover")]
    cover: Option<String>,
    #[serde(deserialize_with = "length")]
    duration: Duration,
    explicit: bool,
    #[serde(deserialize_with = "id")]
    isrc: Option<String>,
    /// The slug of the provider the track is from, where the sender said.
    #[serde(deserialize_with = "provider", skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    /// These and the empty lists below tell the others nothing, but Sonora 0.47 cannot read a
    /// track without them.
    popularity: u32,
    track_number: u32,
    disc_number: u32,
    #[serde(skip_deserializing)]
    tags: [(); 0],
    #[serde(skip_deserializing)]
    languages: [(); 0],
    #[serde(skip_deserializing)]
    credits: [(); 0],
}

impl Track {
    /// Whether the track means anything to the other members.
    fn shareable(&self) -> bool {
        self.id
            .as_deref()
            .is_some_and(|id| !id.starts_with(LOCAL_PREFIX))
    }
}

/// An artist credited on a track.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
struct Artist {
    #[serde(deserialize_with = "text")]
    name: String,
    #[serde(deserialize_with = "id")]
    id: Option<String>,
    /// Whether the credit is the account that uploaded the song.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    channel: bool,
}

/// A [`Playback`] already serialized, since it goes to every member and to whoever joins later.
#[derive(Clone, Debug)]
pub struct Encoded(Arc<RawValue>);

impl Encoded {
    pub fn new(state: &Playback) -> serde_json::Result<Self> {
        serde_json::value::to_raw_value(state).map(|text| Self(text.into()))
    }

    /// How many bytes it takes.
    pub fn size(&self) -> usize {
        self.0.get().len()
    }
}

impl<'de> Deserialize<'de> for Encoded {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        Box::<RawValue>::deserialize(input).map(|text| Self(text.into()))
    }
}

impl Serialize for Encoded {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

/// Reads no more than `MOST` items of a list, and passes over the rest without keeping it.
struct First<T, const MOST: usize>(std::marker::PhantomData<T>);

impl<'de, T: Deserialize<'de>, const MOST: usize> Visitor<'de> for First<T, MOST> {
    type Value = Vec<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a list")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Vec<T>, A::Error> {
        let mut kept = Vec::new();
        while kept.len() < MOST {
            let Some(item) = items.next_element()? else {
                return Ok(kept);
            };
            kept.push(item);
        }
        while items.next_element::<IgnoredAny>()?.is_some() {}
        Ok(kept)
    }
}

fn upcoming<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Track>, D::Error> {
    input.deserialize_seq(First::<Track, MAX_UPCOMING>(std::marker::PhantomData))
}

/// The marks of the tracks that are kept, of which there are no more than those tracks.
fn queued<'de, D: Deserializer<'de>>(input: D) -> Result<HashSet<usize>, D::Error> {
    let marks = First::<usize, MAX_UPCOMING>(std::marker::PhantomData);
    Ok(input.deserialize_seq(marks)?.into_iter().collect())
}

fn artists<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Artist>, D::Error> {
    input.deserialize_seq(First::<Artist, ARTISTS>(std::marker::PhantomData))
}

/// A title or name, cut short. Control characters are no part of one, and each would take six
/// times its room on the way out.
fn text<'de, D: Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    let text = String::deserialize(input)?;
    Ok(text
        .chars()
        .filter(|c| !c.is_control())
        .take(TEXT)
        .collect())
}

/// An id, or `None` for one no provider would hand out. An id cut short would name another song.
fn id<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    let id = Option::<String>::deserialize(input)?;
    Ok(id.filter(|id| !id.is_empty() && id.len() <= ID && !id.chars().any(char::is_control)))
}

fn cover<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    Option::deserialize(input).map(clean::picture)
}

fn provider<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(input)?.and_then(clean::slug))
}

fn length<'de, D: Deserializer<'de>>(input: D) -> Result<Duration, D::Error> {
    Duration::deserialize(input).map(|length| length.min(LONGEST))
}

#[cfg(test)]
pub mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// A track with as much about it as the clients send, the way they send it.
    pub fn track(index: usize) -> Value {
        let artist = |n: usize| format!("Gewandhausorchester und Rundfunkchor Leipzig {n}");
        json!({
            "id": format!("4uLU6hMCjMI75M1A2tKU{index:02}"),
            "name": format!(
                "Symphony No. {index} in D Minor, Op. 125 \"Choral\": IV. Finale. Presto \
                 (\u{201e}O Freunde, nicht diese T\u{f6}ne!\u{201c}) \u{2013} Allegro assai \u{2013} Allegro assai vivace. \
                 Alla marcia \u{2013} Andante maestoso \u{2013} Adagio ma non troppo, ma divoto (2024 Remaster)"
            ),
            "subtitle_len": 0,
            "playable": true,
            "artists": (0..12).map(artist).collect::<Vec<_>>().join(", "),
            "artist_refs": (0..12)
                .map(|n| json!({ "name": artist(n), "id": format!("2wOqMjp9TyABvtHdOSOT{n:02}") }))
                .collect::<Vec<_>>(),
            "album": "Beethoven: The Nine Symphonies, Overtures and the Violin Concerto (Live)",
            "album_artist": "Gewandhausorchester",
            "album_id": "7oMpTCJbLLTvBWVrSXqcdw",
            "cover": format!("https://lh3.googleusercontent.com/{}=w544-h544-l90-rj", "a".repeat(160)),
            "duration": { "secs": 1450, "nanos": 500_000_000 },
            "added_at": null,
            "release_date": null,
            "popularity": 0,
            "explicit": false,
            "track_number": 0,
            "disc_number": 0,
            "genres": [],
            "added_by": null,
            "playcount": null,
            "isrc": "DEF056730101",
            "tags": [],
            "moods": [],
            "bpm": null,
            "languages": [],
            "provider": "youtube",
        })
    }

    fn message(state: Value) -> String {
        json!({ "type": "state", "state": state, "seq": 1 }).to_string()
    }

    fn read(state: Value) -> Option<Playback> {
        match serde_json::from_str(&message(state)).ok()? {
            Request::State { state, .. } => Some(*state),
            _ => None,
        }
    }

    /// What the other members are told of a state.
    fn told(state: Value) -> Value {
        serde_json::to_value(read(state).expect("the state reads")).unwrap()
    }

    #[test]
    fn a_full_queue_passes_as_it_is() {
        let tracks = (0..100).map(track).collect::<Vec<_>>();
        let sent = json!({
            "track": track(100), "upcoming": tracks, "queued": [0, 1, 99],
            "playing": true, "position": 1_234, "at": 0,
        });
        assert!(message(sent.clone()).len() < crate::MAX_MESSAGE);
        let told = told(sent.clone());
        for key in ["queued", "playing", "position"] {
            assert_eq!(told[key], sent[key], "{key}");
        }
        let kept = |state: &Value| {
            let upcoming = state["upcoming"].as_array().unwrap().iter();
            upcoming
                .chain([&state["track"]])
                .map(|track| {
                    let fields = [
                        "id",
                        "name",
                        "playable",
                        "artists",
                        "artist_refs",
                        "album",
                        "album_artist",
                        "album_id",
                        "cover",
                        "duration",
                        "explicit",
                        "isrc",
                        "provider",
                    ];
                    fields.map(|field| track[field].clone())
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(kept(&told), kept(&sent));
    }

    /// Apps that know nothing of tokens send none.
    #[test]
    fn a_token_is_optional() {
        for (sent, read) in [(json!(null), None), (json!("a"), Some("a"))] {
            let mut create =
                json!({ "type": "create", "version": 1, "name": "A", "provider": "spotify" });
            let mut join = json!({ "type": "join", "version": 1, "code": "1", "name": "A",
                "providers": [] });
            for request in [&mut create, &mut join] {
                let old = serde_json::from_value(request.clone()).unwrap();
                request["token"] = sent.clone();
                let new = serde_json::from_value(request.clone()).unwrap();
                for (request, expected) in [(old, None), (new, read)] {
                    let (Request::Create { token, .. } | Request::Join { token, .. }) = request
                    else {
                        panic!("{request:?}");
                    };
                    assert_eq!(token.as_deref(), expected);
                }
            }
        }
    }

    /// Sonora 0.47 reads a track only with every field its own type had.
    #[test]
    fn the_first_apps_can_read_every_track() {
        let told = told(json!({ "track": { "id": "a" }, "playing": true, "position": 0 }));
        let track = told["track"].as_object().unwrap();
        for field in [
            "name",
            "playable",
            "artists",
            "artist_refs",
            "album",
            "duration",
            "popularity",
            "explicit",
            "track_number",
            "disc_number",
            "tags",
            "languages",
            "credits",
        ] {
            assert!(track.contains_key(field), "{field}");
        }
        assert_eq!(track["credits"], json!([]));
    }

    #[test]
    fn files_are_left_out_and_the_marks_follow() {
        let file = "local:/home/a/x.flac";
        let told = told(json!({
            "track": { "id": file },
            "upcoming": [{ "id": "a" }, { "id": file }, { "id": "b" }, { "id": null }, { "id": "c" }],
            "queued": [1, 2, 4],
            "playing": true, "position": 0,
        }));
        assert_eq!(told["track"], Value::Null);
        let upcoming = told["upcoming"].as_array().unwrap().iter();
        let ids: Vec<_> = upcoming.map(|track| &track["id"]).collect();
        assert_eq!(ids, ["a", "b", "c"]);
        assert_eq!(told["queued"], json!([1, 2]));
    }

    #[test]
    fn a_shared_track_carries_only_an_https_cover() {
        let cover = "https://i.scdn.co/image/a";
        let told = told(json!({
            "track": { "id": "a", "cover": "http://192.168.1.1/x" },
            "upcoming": [{ "id": "b", "cover": cover }, { "id": "c", "cover": "file:///dev/zero" }],
            "playing": true, "position": 0,
        }));
        assert_eq!(told["track"]["cover"], Value::Null);
        assert_eq!(told["upcoming"][0]["cover"], cover);
        assert_eq!(told["upcoming"][1]["cover"], Value::Null);
    }

    #[test]
    fn a_state_of_other_types_is_refused() {
        for (field, value) in [
            ("track", json!({ "id": 1 })),
            ("track", json!({ "id": "a", "name": null })),
            ("track", json!({ "id": "a", "duration": 200 })),
            ("track", json!("a")),
            ("upcoming", json!([1])),
            ("queued", json!(["a"])),
            ("queued", json!([-1])),
            ("position", json!(1.5)),
            ("playing", json!("yes")),
        ] {
            let mut state = json!({ "track": { "id": "a" }, "playing": true, "position": 0 });
            assert!(read(state.clone()).is_some());
            state[field] = value.clone();
            assert!(read(state).is_none(), "{field}: {value}");
        }
    }

    #[test]
    fn a_track_carries_no_more_than_a_track_needs() {
        let told = told(json!({
            "track": {
                "id": "a",
                "name": format!("a\u{0}{}", "é".repeat(100_000)),
                "artist_refs": vec![json!({ "name": "a", "id": "b".repeat(ID + 1) }); 1_000],
                "duration": { "secs": u64::MAX, "nanos": 0 },
                "provider": "Not A Slug",
                "lyrics": "x".repeat(1_000),
            },
            "upcoming": vec![json!({ "id": "a" }); 5_000],
            "queued": (0..5_000).collect::<Vec<_>>(),
            "playing": true, "position": u64::MAX,
        }));
        let track = &told["track"];
        assert_eq!(track["name"].as_str().unwrap().chars().count(), TEXT);
        assert!(track["name"].as_str().unwrap().starts_with("aé"));
        assert_eq!(track["artist_refs"].as_array().unwrap().len(), ARTISTS);
        assert_eq!(track["artist_refs"][0]["id"], Value::Null);
        assert_eq!(track["duration"]["secs"], LONGEST.as_secs());
        assert_eq!(track.get("provider"), None);
        assert_eq!(track.get("lyrics"), None);
        assert_eq!(told["upcoming"].as_array().unwrap().len(), MAX_UPCOMING);
        assert_eq!(told["queued"].as_array().unwrap().len(), MAX_UPCOMING);
        assert_eq!(told["position"], LONGEST.as_millis() as u64);
    }

    /// serde_json reads the text under this key as JSON of its own, so nesting hidden in it must
    /// not get past the limit that protects the stack. A stack that overflows takes the whole
    /// process down, so the message is read in a process of its own.
    #[test]
    fn nesting_hidden_in_text_does_not_overflow_the_stack() {
        const CHILD: &str = "SONORA_SESSIONS_NESTED";
        if std::env::var_os(CHILD).is_none() {
            let name = "protocol::tests::nesting_hidden_in_text_does_not_overflow_the_stack";
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(child.status.success(), "{child:?}");
            return;
        }
        let mut nested = "0".to_owned();
        while nested.len() < 200_000 {
            nested = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120));
            nested = json!({ "$serde_json::private::RawValue": nested }).to_string();
        }
        let read = std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                assert!(serde_json::from_str::<Value>(&nested).is_err());
                // a track has no room for it either, whatever the field
                for state in [
                    format!(r#"{{"track":{nested},"playing":true,"position":0}}"#),
                    format!(r#"{{"track":{{"id":{nested}}},"playing":true,"position":0}}"#),
                    format!(r#"{{"track":{{"id":"a","x":{nested}}},"playing":true,"position":0}}"#),
                    format!(r#"{{"upcoming":[{nested}],"playing":true,"position":0}}"#),
                ] {
                    let message = format!(r#"{{"type":"state","state":{state}}}"#);
                    if let Ok(request) = serde_json::from_str::<Request>(&message) {
                        assert!(!format!("{request:?}").contains("private"));
                    }
                }
            });
        read.unwrap().join().unwrap();
    }
}
