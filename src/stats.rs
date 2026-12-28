//! How many people use the server over time: a sample a minute, kept in a file so that it outlives
//! a restart, and a page behind a password that draws it.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, Result};
use axum::extract::{Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse as _, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};

use crate::hub::Hub;

/// How often the people in sessions are counted.
const EVERY: Duration = Duration::from_secs(60);
const DAY: u64 = 24 * 60 * 60;
/// How long a sample is kept, in seconds.
const KEPT: u64 = 365 * DAY;
/// The file the samples go to when `STATS_FILE` names none.
const FILE: &str = "stats.csv";
/// What the page may load, which is nothing from anywhere else.
const POLICY: &str = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; \
                      connect-src 'self'; frame-ancestors 'none'";

/// How many people were in how many sessions at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Sample {
    /// Seconds since the Unix epoch.
    pub at: u64,
    pub people: usize,
    pub sessions: usize,
}

impl Sample {
    /// Reads a line of the file, or `None` for one that was cut short.
    fn read(line: &str) -> Option<Self> {
        let mut fields = line.split(',');
        let sample = Self {
            at: fields.next()?.parse().ok()?,
            people: fields.next()?.parse().ok()?,
            sessions: fields.next()?.parse().ok()?,
        };
        fields.next().is_none().then_some(sample)
    }

    fn line(&self) -> String {
        format!("{},{},{}\n", self.at, self.people, self.sessions)
    }
}

/// How far back the chart goes.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Range {
    #[default]
    Day,
    Week,
    Month,
    Year,
}

impl Range {
    /// How long it is and how long one point of the chart stands for, both in seconds.
    fn spans(self) -> (u64, u64) {
        match self {
            Self::Day => (DAY, 5 * 60),
            Self::Week => (7 * DAY, 30 * 60),
            Self::Month => (30 * DAY, 2 * 60 * 60),
            Self::Year => (KEPT, DAY),
        }
    }
}

#[derive(Deserialize)]
struct Asked {
    #[serde(default)]
    range: Range,
}

/// What the page draws.
#[derive(Serialize)]
struct Answer {
    now: Sample,
    from: u64,
    /// How long one point stands for, in seconds.
    step: u64,
    points: Vec<Sample>,
}

/// The samples of the last year.
pub struct Stats {
    hub: Arc<Hub>,
    password: String,
    file: PathBuf,
    samples: Mutex<VecDeque<Sample>>,
}

impl Stats {
    /// Reads what an earlier run counted and starts counting. `None` without `STATS_PASSWORD`,
    /// where nothing is counted or written. A file that cannot be read costs the old samples and
    /// never keeps the server from starting.
    pub fn from_env(hub: Arc<Hub>) -> Result<Option<Arc<Self>>> {
        let password = match std::env::var("STATS_PASSWORD") {
            Ok(password) if !password.is_empty() => password,
            _ => return Ok(None),
        };
        let file = std::env::var_os("STATS_FILE").map_or_else(|| FILE.into(), PathBuf::from);
        let samples = load(&file, now()).unwrap_or_else(|error| {
            tracing::warn!("starting without the earlier stats: {error:#}");
            VecDeque::new()
        });
        let stats = Arc::new(Self {
            samples: Mutex::new(samples),
            hub,
            password,
            file,
        });
        let counting = stats.clone();
        std::thread::Builder::new()
            .name("stats".to_owned())
            .spawn(move || {
                loop {
                    counting.count();
                    std::thread::sleep(EVERY);
                }
            })
            .context("cannot start counting")?;
        Ok(Some(stats))
    }

    /// The page and what it draws, both behind the password.
    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/stats", get(|| async { Html(include_str!("stats.html")) }))
            .route("/stats/data", get(data))
            .layer(middleware::from_fn_with_state(self.clone(), guard))
            .with_state(self)
    }

    fn sample(&self) -> Sample {
        let (people, sessions) = self.hub.load();
        Sample {
            at: now(),
            people,
            sessions,
        }
    }

    /// Takes one sample. One that cannot be written still shows until the server restarts.
    fn count(&self) {
        let sample = self.sample();
        {
            let mut samples = self.lock();
            samples.push_back(sample);
            while samples
                .front()
                .is_some_and(|first| first.at + KEPT < sample.at)
            {
                samples.pop_front();
            }
        }
        let written = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.file)
            .and_then(|mut file| file.write_all(sample.line().as_bytes()));
        if let Err(error) = written {
            tracing::warn!("cannot write to {}: {error}", self.file.display());
        }
    }

    /// Whether the request carries the password. The user name may be anything.
    fn lets_in(&self, headers: &HeaderMap) -> bool {
        let given = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()?.strip_prefix("Basic "))
            .and_then(|encoded| STANDARD.decode(encoded).ok())
            .and_then(|decoded| String::from_utf8(decoded).ok());
        given
            .as_deref()
            .and_then(|given| given.split_once(':'))
            .is_some_and(|(_, password)| same(password, &self.password))
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<Sample>> {
        self.samples
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Compares in a time that does not tell how much of the password was right.
fn same(given: &str, password: &str) -> bool {
    given.len() == password.len()
        && given
            .bytes()
            .zip(password.bytes())
            .fold(0, |differ, (a, b)| differ | (a ^ b))
            == 0
}

async fn guard(State(stats): State<Arc<Stats>>, request: Request, next: Next) -> Response {
    let mut response = match stats.lets_in(request.headers()) {
        true => next.run(request).await,
        false => (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Basic realm=\"stats\"")],
        )
            .into_response(),
    };
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    headers.insert(header::CONTENT_SECURITY_POLICY, POLICY.parse().unwrap());
    response
}

async fn data(State(stats): State<Arc<Stats>>, Query(asked): Query<Asked>) -> Json<Answer> {
    let now = stats.sample();
    let (span, step) = asked.range.spans();
    let from = now.at.saturating_sub(span);
    let points = peaks(&stats.lock(), from, step);
    Json(Answer {
        now,
        from,
        step,
        points,
    })
}

/// The busiest moment of every `step` seconds since `from`. A step without a sample, when the
/// server was down, has no point.
fn peaks(samples: &VecDeque<Sample>, from: u64, step: u64) -> Vec<Sample> {
    let first = samples.partition_point(|sample| sample.at < from);
    let mut points: Vec<Sample> = Vec::new();
    for sample in samples.range(first..) {
        let at = sample.at / step * step;
        match points.last_mut() {
            Some(point) if point.at == at => {
                point.people = point.people.max(sample.people);
                point.sessions = point.sessions.max(sample.sessions);
            }
            _ => points.push(Sample { at, ..*sample }),
        }
    }
    points
}

/// Reads the samples of the last year from `file` and writes the file anew without the others, so
/// that it never grows past a year and a line cut short does not spoil the next one.
fn load(file: &PathBuf, now: u64) -> Result<VecDeque<Sample>> {
    let text = match fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(VecDeque::new()),
        Err(error) => {
            return Err(error).with_context(|| format!("cannot read {}", file.display()));
        }
    };
    let mut samples: VecDeque<Sample> = text
        .lines()
        .filter_map(Sample::read)
        .filter(|sample| sample.at + KEPT >= now)
        .collect();
    // the clock may have been set back between two samples
    samples
        .make_contiguous()
        .sort_unstable_by_key(|sample| sample.at);
    let mut kept = String::with_capacity(text.len());
    for sample in &samples {
        let _ = write!(kept, "{}", sample.line());
    }
    let fresh = file.with_extension("new");
    fs::write(&fresh, kept)
        .and_then(|()| fs::rename(&fresh, file))
        .with_context(|| format!("cannot write {}", file.display()))?;
    Ok(samples)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(at: u64, people: usize) -> Sample {
        Sample {
            at,
            people,
            sessions: 1,
        }
    }

    /// A point is the busiest moment of its step, and a step the server was down for has none.
    #[test]
    fn a_point_is_the_peak_of_its_step() {
        let samples = [(10, 9), (60, 2), (90, 5), (119, 3), (240, 1)]
            .map(|(at, people)| sample(at, people))
            .into();
        assert_eq!(peaks(&samples, 60, 60), vec![sample(60, 5), sample(240, 1)]);
    }

    /// A line cut short by a crash is dropped together with what is older than a year.
    #[test]
    fn loading_drops_old_and_broken_lines() {
        let file = std::env::temp_dir().join(format!("sessions-stats-{}.csv", std::process::id()));
        fs::write(&file, format!("1,8,1\n{KEPT},4,1\n{},5,1\n17", KEPT + 60)).unwrap();
        let samples = load(&file, KEPT + 60).unwrap();
        let text = fs::read_to_string(&file).unwrap();
        fs::remove_file(&file).unwrap();
        assert_eq!(samples, [sample(KEPT, 4), sample(KEPT + 60, 5)]);
        assert_eq!(text, format!("{KEPT},4,1\n{},5,1\n", KEPT + 60));
    }

    #[test]
    fn only_the_password_lets_in() {
        let stats = Stats {
            hub: Arc::new(Hub::new(1)),
            password: "a:secret".to_owned(),
            file: PathBuf::new(),
            samples: Mutex::default(),
        };
        let lets_in = |value: String| {
            let headers = [(header::AUTHORIZATION, value.parse().unwrap())];
            stats.lets_in(&headers.into_iter().collect())
        };
        assert!(lets_in(format!("Basic {}", STANDARD.encode("me:a:secret"))));
        assert!(!lets_in(format!(
            "Basic {}",
            STANDARD.encode("me:a:secreT")
        )));
        assert!(!lets_in(format!("Basic {}", STANDARD.encode("a:secret"))));
        assert!(!lets_in("Bearer a:secret".to_owned()));
        assert!(!stats.lets_in(&HeaderMap::new()));
    }
}
