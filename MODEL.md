# The model

What a session is made of, which queue is which, and what each side is allowed to do. The wire
types themselves live in [`src/protocol.rs`](src/protocol.rs), the rules that apply them in
[`src/hub.rs`](src/hub.rs), and Sonora's own half in `crates/state/src/listening/` of the app.

## A session

A session is a six-digit code, the provider it was opened on, what it asks of its members, those
members, and **one** playback state

| Field      | Meaning                                                                        |
| ---------- | ------------------------------------------------------------------------------ |
| `code`     | Six digits, how anyone joins                                                   |
| `provider` | The slug the host opened the session on                                        |
| `needs`    | The features every member has to have, below. Empty until one of them needs it |
| `members`  | Up to 16 seats, in the order they came; exactly one is the host                 |
| `state`    | The session queue, below. `None` until someone shares something                |

A session that empties lingers for two minutes, so a client whose connection dropped comes back
to the same code. The first to come back becomes its host.

## The queues

### The session queue

The one `Playback` the server holds, and the only shared truth:

| Field      | Meaning                                                                        |
| ---------- | ------------------------------------------------------------------------------ |
| `track`    | The song the session plays, or `None` while nobody plays anything shareable    |
| `upcoming` | What follows it, in order, at most 100                                         |
| `queued`   | Which of `upcoming` were queued by hand, by index                              |
| `playing`  | Whether the session is playing or paused                                       |
| `position` | Where `track` was, in milliseconds, at `at`                                    |
| `at`       | The **server's** clock when the state arrived; whatever a client sends is overwritten |

Each entry is the sharer's own track object with the slug of the provider it came from beside it
(`provider`). The server drops tracks whose id starts with `local:`, since a file on one person's
disk means nothing to anyone else. It also takes off a `cover` or an `added_by.avatar` that is not
an `https://` address, since every member's app loads them. The rest it passes on without reading.

### A member's own queue

What that one app actually plays. It is not shared and never has to match the session's one
exactly:

- Songs of the session queue this member's provider does not have are **left out here** and
  **kept in the session queue**, so one member lacking a song does not take it from everyone else.
- A song found on this provider plays as that provider's own release, which may be a different
  length or a clean copy of the shared one.
- What this member's collection holds beyond what the session knows plays on after the session's
  own upcoming songs, and is shared back as the tail of the session queue.

So the session queue is never one member's queue: it is the last one that was shared, with
everyone's unplayable songs still in it.

### There is no separate host queue

At the protocol level the host's queue is an ordinary member queue. The host is privileged in what
it may *announce*, not in what it holds — see below.

## Who may do what

The server is deliberately thin: **any** member may set the session state. Everything else is in
Sonora.

| Action                                            | Host | Member | Enforced by                 |
| ------------------------------------------------- | :--: | :----: | --------------------------- |
| Open a session and choose its `provider`          |  ✓   |   —    | server (`Create`)           |
| Join with a code                                  |  —   |   ✓    | server (`Join`)             |
| Play, pause, seek, change song, change the queue  |  ✓   |   ✓    | nothing; any `State` is taken |
| Say which provider they listen on                 |  ✓   |   ✓    | server (`Provider`)         |
| Decide what the session asks of its members       |  —   |   —    | nobody; joining settles it  |
| Remove someone else                               |  ✓   |   —    | server (`Kick`)             |
| End the session for everyone                      |  ✓   |   —    | server (a host's `Leave`)   |
| Leave on their own                                |  —   |   ✓    | server (`Leave`)            |
| Announce that the song played out, and move the session to the next one | ✓ | — | the app |
| Move the session on when its song is over and nobody here played it | ✓ | — | the app |
| Move the session off a song this provider lacks, by starting another one | ✓ | — | the app |

The last three are the host's whole extra job: without one chosen announcer every member would
pull the others to its own idea of what comes next, and a session whose song nobody present can
play would stand still forever.

What the server does on its own:

- hands out member ids and the session code,
- stamps every state with its own clock, so one member's wrong clock cannot drag the others,
- echoes each sender its own `seq` back, so a client knows which states are older than its own,
- strips local files and caps `upcoming` at 100,
- holds the limits: 16 members, 10 000 sessions, 3 live sessions and 32 connections per address,
  20 wrong codes per ten minutes,
- hands the host over to whoever came next when a host's connection *drops*, but ends the session
  when a host *leaves*.

## What a session asks of its members

A client lists its `features` when it creates or joins: names of rules every member has to follow
for the session to work at all, as against something one of them can simply go without. A session
asks for nothing until a member needs it, and `needs` only ever grows.

The server reads one name itself, `cross-provider`, because who may join is its own job. Every
other name it matches without reading, so a feature the members have to agree on ships without
the server knowing of it.

### Who gets in

Taken in order, for a joiner against the session:

1. The session already asks `cross-provider` and the joiner did not list it → `Unsupported`. Its
   members have been playing songs of several providers, and an app that cannot find them would
   hear tracks it cannot play.
2. The joiner listens on another provider, lists `cross-provider`, and so does every member
   already in → it keeps its own provider, and the session asks `cross-provider` from now on.
3. The joiner has an account for the session's provider → it joins on that one, and Sonora
   switches to it.
4. Otherwise → `Provider`, naming the session's provider to sign in to.

So a session stays single-provider while everyone is on the host's service, which is what lets an
older app join one a newer app opened. It turns cross-provider the moment someone of another
service comes in, and never turns back.

A member switching service inside the session goes through the same rule: `Provider` takes the
session cross-provider where every member can match, and is ignored where one of them cannot, so
nobody drags the others somewhere they cannot follow.

### Listening together across providers

- Each track travels with the provider it came from and enough to find it again: title, artists,
  album, length and ISRC.
- Each app looks the other providers' songs up on its own, by ISRC first and by name second, and
  plays its own release while handing the session back the track as it was shared.
- A song this provider does not have, cannot be looked up, or will not load holds that one
  member until the session moves on. Everyone else carries on.

## Not settled yet

- Whether a member is allowed to drive playback is nobody's decision today. If that is ever to be
  the host's call, it belongs on the server, next to `Kick`.
- `needs` never shrinks, so a session stays cross-provider after the member who made it so has
  left.
