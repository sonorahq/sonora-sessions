# sonora-sessions

The server behind Sonora Sessions.

## Run

```sh
docker build -t sonora-sessions .
docker run -d -p 127.0.0.1:8080:8080 --name sonora-sessions sonora-sessions
```

Or without Docker: `cargo run --release`.

| Variable          | Default                | Meaning                                                  |
| ----------------- | ---------------------- | -------------------------------------------------------- |
| `PORT`            | `8080`                 | Port to listen on                                        |
| `RUST_LOG`        | `sonora_sessions=info` | Log level                                                |
| `MAX_CONNECTIONS` | `100000` in the image  | People connected at once, about 9 KiB each while idle   |
| `TRUSTED_PROXIES` | Cloudflare's ranges   | Comma-separated proxy ranges whose `CF-Connecting-IP` and `X-Forwarded-For` are believed |
| `STATS_PASSWORD`  | none                   | Password of the `/stats` page. Without one there is no page and nothing is counted |
| `STATS_FILE`      | `/data/stats.csv` in the image | File the counts are saved to. Mount a volume at `/data` to keep them when the container is replaced |
| `SESSIONS_FILE`   | `/data/sessions.json` in the image | File the sessions are saved to while the server restarts. Without one a restart ends every session |

Put it behind a reverse proxy with TLS and WebSocket upgrades allowed, on the same machine or in
its private network. The proxy has to send `X-Forwarded-For`, since the limits below count per
address, and it is believed from any private address. For that reason the server's own port must
not be open to the internet: a container sees such visitors come from its own private gateway. A
proxy that reaches the server from a public address has to be listed in `TRUSTED_PROXIES`, which
replaces Cloudflare's ranges, so list those as well if you use both.

## Endpoints

| Path          | Answer                                          |
| ------------- | ----------------------------------------------- |
| `GET /`       | `sonora-sessions`                               |
| `GET /health` | `ok` while the server is up                     |
| `GET /ws`     | The WebSocket Sonora connects to. Requests with an `Origin`, which web pages send, get a 403 |
| `GET /stats`  | A chart of the people in sessions over the last day, week, month or year. Any user name works with `STATS_PASSWORD` |
| `GET /stats/data` | The same data as JSON. `range` is `day`, `week`, `month` or `year` |

The server counts people and sessions once a minute and keeps the counts for a year. They contain
no names, addresses or codes.

`sonora-sessions health` exits with 0 while the local server answers `/health`. The Docker image
uses it as its health check.

## Restarts

On `SIGTERM` or Ctrl+C the server saves its sessions to `SESSIONS_FILE`. The next start restores them
and deletes the file. Sonora reconnects by itself and rejoins with the same code. Members have two
minutes to come back, and sessions saved more than two minutes ago are discarded. A server that
crashes or is killed saves nothing.

The file contains the names, addresses and tokens of the members and what each session plays. Only
the user the server runs as can read it. Mount a volume at `/data` to keep it when the container is
replaced.

## Limits

| Per              | Connections | Live sessions started | Wrong codes in ten minutes |
| ---------------- | ----------: | --------------------: | -------------------------: |
| Address          |          32 |                     3 |                         20 |
| IPv6 `/48`       |         256 |                    24 |                        160 |
| IPv6 `/32`       |        4096 |                   384 |                       2560 |

An address is an IPv4 address or an IPv6 `/64`. While the whole server hears more than 1000 wrong
codes in ten minutes, an address gets 5, a `/48` gets 40 and a `/32` gets 640. A join turned down
for any other reason counts as a wrong code too.

A session ends when one person has been alone in it for 15 minutes.

A message may take 512 KiB. A connection may send 200 messages at once and 30 a second after that.
Starting or joining a session, removing somebody and switching the provider count as eleven each.
One that sends more is read more slowly and loses nothing. A connection ends when it leaves more
than 2 MiB of replies waiting, takes more than 30 seconds for one, or sends nothing for a minute.

The replies waiting for everybody and the messages still on their way in may take 1.5 GiB together.
Past that the address or `/48` with the most of both loses its fullest connections first. What the
sessions play may take 1 GiB together. Past that nobody can start another session, and the state of
a running one may not grow beyond about 107 KiB, which most full queues stay below.

[MODEL.md](MODEL.md) says what a session holds, which queue is which, and what the host, a member
and the server may each do.

## Use it in Sonora

Settings → Playback → Sessions: turn off **Use the official Sonora Sessions server**, type the
server's address, such as `wss://sessions.example.com`, and press **Save**. Sonora keeps it only
once `/health` answers.
