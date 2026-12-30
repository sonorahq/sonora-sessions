# The model

What a session is made of, which queue is which, and what each side is allowed to do. The wire
types themselves live in [`src/protocol.rs`](src/protocol.rs), the rules that apply them in
[`src/hub.rs`](src/hub.rs), and Sonora's own half in `crates/state/src/listening/` of the app.

## A session

A session is a six-digit code, the provider it was opened on, what it asks of its members, those
members, and **one** playback state

| Field      | Meaning                                                                        |
| ---------- | ------------------------------------------------------------------------------ |
| `code`     | Six digits, how anyone joins. Removing a member changes it                     |
| `provider` | The slug the host opened the session on                                        |
| `needs`    | The features every member has to have, below. Empty until one of them needs it |
| `members`  | Up to 16 seats, in the order they came; exactly one is the host                 |
| `state`    | The session queue, below. `None` until someone shares something                |

A session that empties lingers for two minutes, so a client whose connection dropped comes back
to the same code. The first to come back becomes its host, unless the host proves to be back in time, below.

A session ends for good when nobody has had company in it for 15 minutes. The server sends `Ended` to
the one member left. Losing the connection and coming back does not start the 15 minutes again.

When the server restarts, it keeps every session and treats each member as one whose connection
dropped at that moment, so the rules below apply to them. The [README](README.md#restarts) says where
the sessions are saved.

### Coming back

A client that lost its connection sends `Join` again with the code it knows. How the server knows it
depends on whether the client gave it a `token`:

- **With a token** it is the same person wherever it comes from and whatever its name is by now. A
  host has a minute to come back as the host. Until then whoever came next stands in: their app
  moves the session on like a host's, but their `Kick` does nothing and their `Leave` takes out only
  them. The host's seat stays free for that minute, so only 15 others fit. After it they are the host.
- **Without one** the server has only its name and address, which anybody in the same house can give
  as well. A host's seat goes to whoever came next at once and for good, and the host who comes back
  is a member like any other. Only a session that emptied takes the first to come back as its host.

A member whose connection dropped before the code changed can still come back with the old one for two
minutes, by either way of being known and also while the server still counts the old connection.
Nobody else can. Neither can anybody from the address a member was removed from, since the one who
was removed could be back under another name, nor with a code older than the last eight.

### Several devices of one listener

The devices of one listener share one place in a session, held by the device that plays. A device
takes the place over by sending `Join` with the session's `token` while another device still has it.
It keeps the name, the position in the list and the host role, gets a new member id, and does not
count against the 16 members. The device that had the place receives an `Error` with the reason
`moved` and stops playing.

`Join` has an optional string field `was` for a device that reconnects after a dropped connection. It
holds the member id the device had. If another device took the place over in the meantime, the server
answers with `moved` and changes nothing. This does not count as a wrong code.

### The token

`token` is an optional string field of `Create` and of `Join`:

```json
{ "type": "create", "version": 1, "name": "Anna", "provider": "spotify", "token": "9f86d081884c7d659a2feaa0c55ad015" }
{ "type": "join", "version": 1, "code": "123456", "name": "Anna", "providers": ["spotify"], "token": "9f86d081884c7d659a2feaa0c55ad015" }
```

- The client makes it up when it starts or joins a session: at least 128 bits from a secure random
  source, as 32 to 128 visible ASCII characters, such as 32 hex digits. The server takes one of any
  other shape for none.
- It sends the same one with every `Join` that brings it back to that session, and makes up another
  one for the next session.
- It gives the token to the listener's other devices only, over the listener's own account.
- It is a password for the member's place in the session. A client keeps it in memory, never logs it
  and never shows it. The server repeats it to nobody, the member itself included.

Nothing in a reply says whether the server knows tokens. An older server passes over the field, and
an older client sends none.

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
(`provider`). The server reads the fields the others need to find and show the song, listed in
[`src/protocol.rs`](src/protocol.rs), and passes on nothing else, so a new field has to be added
there before it reaches anyone. A state with a field of another type is refused, and what is longer
than any real title, list of artists or song is cut short.

- Tracks whose id starts with `local:` are dropped, since a file on one person's disk means nothing
  to anyone else.
- A `cover`, like a member's `image`, is dropped unless it is an `https://` address, since every
  member's app loads it.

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
- strips local files and covers that are not `https://`, and caps `upcoming` at 100,
- takes control, invisible and text direction characters out of names, and numbers a name that
  is taken, as in `Anna (2)`,
- holds the limits: 16 members, 10 000 sessions, and those the [README](README.md#limits) lists,
- gives the seat of a host whose connection *drops* to whoever came next, but ends the session when
  a host *leaves*,
- gives the session a new code when the host removes someone, since the old one would let them back
  in, and tells the others with a new `Joined`. If nothing plays in the session, the state each of
  their apps answers that with is not taken, or removing someone would start another member's music,
- ends a session one person has been alone in for 15 minutes,
- spares a client that reads slowly the states and member lists that newer ones replaced.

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
