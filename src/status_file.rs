use bytes::Bytes;
use http::Request;
use librespot::{
    core::{cache::Cache, http_client::HttpClient},
    playback::player::{PlayerEvent, PlayerEventChannel},
};
use log::warn;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use url::Url;

// The smallest cover at least this wide is fetched (Spotify has 64, 300 and 640 px).
const COVER_MIN_WIDTH: i32 = 160;

#[derive(Default)]
struct Status {
    state: &'static str,
    track: String,
    title: String,
    artist: String,
    album: String,
    duration_ms: u32,
    position_ms: u32,
    at_ms: u64,
    cover: bool,
    serial: u64,
    /// A download runs: Q2 Pod keeps standby off (a card app's `hold=1`).
    hold: bool,
}

/// The file and the state in it, for set_hold and playing.
static CURRENT: Mutex<Option<(PathBuf, Arc<Mutex<Status>>)>> = Mutex::new(None);

/// Says hold=1 while a download runs, so Q2 Pod's standby doesn't stop it.
pub fn set_hold(on: bool) {
    if let Some((path, status)) = CURRENT.lock().unwrap().as_ref() {
        let mut s = status.lock().unwrap();
        if s.hold != on {
            s.hold = on;
            write_status(path, &s);
        }
    }
}

/// Whether the player plays.
pub fn playing() -> bool {
    CURRENT
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|(_, s)| s.lock().unwrap().state == "playing")
}

impl Status {
    fn new(state: &'static str) -> Self {
        Status {
            state,
            ..Default::default()
        }
    }
}

/// Milliseconds on CLOCK_MONOTONIC, the clock a reader on the same machine can compare
/// `at` against to move the position on while playing.
fn now_ms() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is a valid timespec for clock_gettime to fill.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000
}

/// s on one line, cut to 255 bytes on a character boundary: Q2 Pod reads 1,534 bytes of the file.
fn one_line(s: &str) -> String {
    let mut end = s.len().min(255);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].replace(['\n', '\r'], " ")
}

/// Writes path whole, through a temporary file and a rename, so a reader never sees half of it.
pub(crate) fn write_atomic(path: &Path, data: &[u8]) {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    if let Err(e) = fs::write(&tmp, data).and_then(|_| fs::rename(&tmp, path)) {
        warn!("Could not write {}: {e}", path.display());
    }
}

fn write_status(path: &Path, s: &Status) {
    let out = format!(
        "state={}\ntrack={}\ntitle={}\nartist={}\nalbum={}\nduration={}\nposition={}\nat={}\ncover={}\nhold={}\n",
        s.state,
        s.track,
        s.title,
        s.artist,
        s.album,
        s.duration_ms,
        s.position_ms,
        s.at_ms,
        s.cover as u8,
        s.hold as u8
    );
    write_atomic(path, out.as_bytes());
}

fn cover_path(path: &Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".jpg");
    p.into()
}

async fn fetch_cover(client: &HttpClient, url: &str) -> Option<Bytes> {
    let req = Request::get(url).body(Bytes::new()).ok()?;
    match client.request_body(req).await {
        Ok(body) => Some(body),
        Err(e) => {
            warn!("Could not fetch cover {url}: {e}");
            None
        }
    }
}

/// Keeps `path` up to date with the player's state for another program to show: the Connect
/// session (`state=none` without one), playing, paused or stopped, the track's metadata and its
/// position at `at` (CLOCK_MONOTONIC ms). Each track's cover is fetched to `path.jpg`, and
/// `cover=1` once that file holds the current track's.
pub fn run(
    mut events: PlayerEventChannel,
    path: PathBuf,
    proxy: Option<Url>,
    cache: Option<Cache>,
) {
    let status = Arc::new(Mutex::new(Status::new("none")));
    write_status(&path, &status.lock().unwrap());
    *CURRENT.lock().unwrap() = Some((path.clone(), status.clone()));
    let client = Arc::new(HttpClient::new(proxy.as_ref()));

    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            let mut s = status.lock().unwrap();
            match event {
                PlayerEvent::SessionConnected { .. } => {
                    let (serial, hold) = (s.serial.wrapping_add(1), s.hold);
                    *s = Status {
                        serial,
                        hold,
                        ..Status::new("stopped")
                    };
                }
                PlayerEvent::SessionDisconnected { .. } => {
                    let (serial, hold) = (s.serial.wrapping_add(1), s.hold);
                    *s = Status {
                        serial,
                        hold,
                        ..Status::new("none")
                    };
                }
                PlayerEvent::TrackChanged { audio_item } => {
                    s.serial = s.serial.wrapping_add(1);
                    s.track = audio_item.track_id.to_id().unwrap_or_default();
                    s.title = one_line(&audio_item.name);
                    s.duration_ms = audio_item.duration_ms;
                    (s.artist, s.album) = audio_item.unique_fields.artist_album();
                    s.artist = one_line(&s.artist);
                    s.album = one_line(&s.album);
                    s.cover = false;
                    if let Some(jpeg) = cache
                        .as_ref()
                        .and_then(|cache| cache.offline_cover(&s.track))
                    {
                        write_atomic(&cover_path(&path), &jpeg);
                        s.cover = true;
                    }

                    let mut covers = audio_item.covers;
                    covers.sort_by_key(|c| c.width);
                    let cover = covers
                        .iter()
                        .find(|c| c.width >= COVER_MIN_WIDTH)
                        .or(covers.last())
                        .map(|c| c.url.clone());
                    if let Some(url) = cover {
                        let (status, client, path, cache) =
                            (status.clone(), client.clone(), path.clone(), cache.clone());
                        let serial = s.serial;
                        tokio::spawn(async move {
                            let Some(jpeg) = fetch_cover(&client, &url).await else {
                                return;
                            };
                            let mut s = status.lock().unwrap();
                            if s.serial == serial {
                                write_atomic(&cover_path(&path), &jpeg);
                                if let Some(cache) = cache {
                                    if let Err(e) = cache.save_offline_cover(&s.track, &jpeg) {
                                        warn!("Could not cache cover: {e}");
                                    }
                                }
                                s.cover = true;
                                write_status(&path, &s);
                            }
                        });
                    }
                }
                PlayerEvent::Playing { position_ms, .. } => {
                    (s.state, s.position_ms, s.at_ms) = ("playing", position_ms, now_ms())
                }
                PlayerEvent::Paused { position_ms, .. } => {
                    (s.state, s.position_ms, s.at_ms) = ("paused", position_ms, now_ms())
                }
                PlayerEvent::Seeked { position_ms, .. }
                | PlayerEvent::PositionCorrection { position_ms, .. } => {
                    (s.position_ms, s.at_ms) = (position_ms, now_ms())
                }
                PlayerEvent::Stopped { .. } => (s.state, s.position_ms) = ("stopped", 0),
                _ => continue,
            }
            write_status(&path, &s);
        }
    });
}
