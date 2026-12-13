//! Spotify as a Q2 Pod card app (`--card-app`, Q2 Pod 2.0.2 and later): the pages of the
//! firmware's generic card-app browser (q2-pod's patch/addon.c and docs/librespot.md), from the
//! level `menu`, over the ops Q2 Pod's built-in browser used. Rows come out in the card-app kinds:
//! `list` (uri the op, context its arguments), `action`, `switch`, `info`, `search` and
//! `nowplaying`; `position` is the op a held Play/Pause sends. A row has one context, so one that
//! carries several arguments joins them with tabs (escaped on the wire), and they are split here.

use super::*;

const MENU: &[(&str, &str)] = &[
    ("liked", "Liked Songs"),
    ("playlists", "Playlists"),
    ("albums", "Albums"),
    ("artists", "Artists"),
    ("queue", "Queue"),
    ("settings", "Playback Settings"),
    ("downloads", "Downloads"),
    ("account", "Account"),
];

fn item(kind: &'static str, uri: &str, context: String, title: &str, subtitle: &str) -> Row {
    Row {
        kind,
        uri: uri.into(),
        context,
        title: tr(title),
        subtitle: tr(subtitle),
        ..Default::default()
    }
}

/// Q2 Pod's language: `LANG` under `[Q2POD]` in /mnt/data/config.ini, "" for English.
fn language() -> String {
    let ini = std::fs::read_to_string("/mnt/data/config.ini").unwrap_or_default();
    let mut ours = false;
    for line in ini.lines().map(str::trim) {
        if line.starts_with('[') {
            ours = line == "[Q2POD]";
        } else if let Some((key, value)) = line.split_once('=').filter(|_| ours) {
            if key.trim() == "LANG" {
                return value.trim().into();
            }
        }
    }
    String::new()
}

/// s in Q2 Pod's language, while Q2 Pod's copy of its pack is there: from the app's own
/// lang/<code>.tsv (lang.py's, from q2-langs), else from that copy, the lines whose key is their
/// English; else s.
fn tr(s: &str) -> String {
    static TABLE: Mutex<Option<(String, HashMap<String, String>)>> = Mutex::new(None);
    let code = language();
    let copy = format!("/mnt/data/q2-lang-{code}.tsv");
    if s.is_empty() || code.is_empty() || code.contains('/') || !Path::new(&copy).exists() {
        return s.into();
    }
    let mut table = TABLE.lock().unwrap();
    if table.as_ref().is_none_or(|(c, _)| *c != code) {
        let mut lines = HashMap::new();
        for file in [copy, format!("lang/{code}.tsv")] {
            for line in std::fs::read_to_string(file).unwrap_or_default().lines() {
                let mut f = line.split('\t');
                if let (Some(key), Some(en), Some(text)) = (f.next(), f.next(), f.next()) {
                    if key == en && !text.is_empty() {
                        lines.insert(key.to_string(), text.to_string());
                    }
                }
            }
        }
        *table = Some((code, lines));
    }
    table
        .as_ref()
        .and_then(|(_, lines)| lines.get(s))
        .cloned()
        .unwrap_or_else(|| s.into())
}

fn info(title: &str, subtitle: &str) -> Row {
    item("info", "", String::new(), title, subtitle)
}

fn page(rows: Vec<Row>) -> Result<Page, Fail> {
    Ok(Page {
        rows,
        ..Default::default()
    })
}

pub(super) async fn run(
    request: &Request,
    link: &mut watch::Receiver<Link>,
    signout: &Signout,
    offline: &Arc<OfflinePlayback>,
    flushed: &mut Option<oneshot::Sender<()>>,
) -> Result<Page, Fail> {
    level(request, link, signout, offline, flushed)
        .await
        .map_err(|Fail(status, message)| Fail(status, tr(&message)))
}

async fn level(
    request: &Request,
    link: &mut watch::Receiver<Link>,
    signout: &Signout,
    offline: &Arc<OfflinePlayback>,
    flushed: &mut Option<oneshot::Sender<()>>,
) -> Result<Page, Fail> {
    let mut args: Vec<String> = request
        .args
        .iter()
        .flat_map(|a| a.split('\t'))
        .map(String::from)
        .collect();
    // a held Play/Pause on a track sends its play context: the track is its last argument
    if request.op == "enqueue" {
        args = args.split_off(args.len().saturating_sub(1));
    }
    let arg = |i: usize| args.get(i).cloned().unwrap_or_default();
    let first = |n: usize| args.len() <= n; // no cursor after the list's own n arguments
    match request.op.as_str() {
        "menu" if matches!(*link.borrow(), Link::Login) => {
            return Ok(Page {
                rows: vec![
                    info("Open Spotify on your phone", "and choose Q2"),
                    info("Both on the same Wi-Fi", ""),
                ],
                message: "refresh".into(), // asked again until paired
                ..Default::default()
            });
        }
        "menu" => {
            let mut rows = vec![
                item("search", "", String::new(), "Search", ""),
                item("nowplaying", "", String::new(), "Now Playing", ""),
            ];
            rows.extend(
                MENU.iter()
                    .map(|&(op, title)| item("list", op, String::new(), title, "")),
            );
            return page(rows);
        }
        "downloads" => {
            return page(vec![
                item(
                    "list",
                    "collections",
                    String::new(),
                    "Downloaded Playlists",
                    "",
                ),
                item("list", "downloaded", String::new(), "Downloaded Tracks", ""),
                item("list", "jobs", String::new(), "Download Progress", ""),
                item(
                    "list",
                    "removeask",
                    "all\t".into(),
                    "Clear All Downloads…",
                    "Keeps login and settings",
                ),
            ]);
        }
        "jobmenu" => {
            let s = arg(0);
            let mut rows: Vec<Row> = [
                ("pause", "Pause"),
                ("resume", "Resume"),
                ("cancel", "Cancel Download"),
                ("retry", "Retry Failed"),
                ("update", "Update Download"),
            ]
            .iter()
            .map(|&(a, title)| item("action", "job", format!("{s}\t{a}"), title, ""))
            .collect();
            rows.push(item(
                "list",
                "removeask",
                format!("collections\t{s}"),
                "Remove Download",
                "",
            ));
            return page(rows);
        }
        "removeask" => {
            let note = offline
                .remove_downloads(&arg(0), &arg(1), false)
                .await?
                .message;
            let warn = match arg(0).as_str() {
                "tracks" => "Track removal can make playlists incomplete",
                _ => "",
            };
            return page(vec![
                info(&note, warn),
                item(
                    "action",
                    "remove",
                    format!("{}\t{}\tconfirm", arg(0), arg(1)),
                    "Remove",
                    "",
                ),
            ]);
        }
        "signoutask" => {
            return page(vec![item(
                "action",
                "signout",
                String::new(),
                "Sign Out",
                "Removes the login and downloads",
            )]);
        }
        "search" if args.len() == 1 => {
            let term = arg(0);
            return page(
                [
                    ("tracks", "Tracks"),
                    ("albums", "Albums"),
                    ("artists", "Artists"),
                    ("playlists", "Playlists"),
                ]
                .iter()
                .map(|&(c, title)| item("list", "search", format!("{c}\t{term}"), title, ""))
                .collect(),
            );
        }
        _ => {}
    }
    let op = request.op.as_str();
    let first_page = match op {
        "liked" => first(0),
        "playlist" | "collection" => first(1),
        _ => false,
    };
    let source = arg(0);
    let request = Request {
        id: request.id.clone(),
        op: op.into(),
        args,
    };
    let mut page = match op {
        "account" if offline_account(offline.cache.as_ref(), &link.borrow()) => Page::default(),
        _ => {
            let refused = librespot::core::audio_key::REFUSED.load(Ordering::Relaxed);
            let page = super::run(&request, link, signout, offline, flushed).await?;
            if matches!(op, "play" | "skip") {
                wait_playing(refused).await?;
            }
            page
        }
    };
    let mut rows: Vec<Row> = page.rows.drain(..).map(|r| card_row(op, r)).collect();
    let top = match op {
        "liked" => Some(item(
            "action",
            "downloadliked",
            String::new(),
            "Download Liked Songs",
            "For offline listening",
        )),
        "playlist" => Some(item(
            "action",
            "download",
            source.clone(),
            "Download Playlist",
            "For offline listening",
        )),
        "collection" => Some(item(
            "list",
            "jobmenu",
            source.clone(),
            "Download Controls",
            "Update, retry, pause, resume or cancel",
        )),
        _ => None,
    };
    if let Some(top) = top.filter(|_| first_page) {
        rows.insert(0, top);
    }
    match op {
        // a track started: firmware with the word opens the app's Now Playing over the list
        "play" | "skip" | "playcollection" | "playdownload" if caps("nowplaying") => {
            page.message = "nowplaying".into()
        }
        "account" => rows.push(item("list", "signoutask", String::new(), "Sign Out", "")),
        "jobs" => page.message = "refresh".into(), // its progress, every 2 s while shown
        _ => {}
    }
    page.rows = rows;
    Ok(page)
}

/// After a play: until the track plays, for at most 5 s. Should Spotify refuse its key, librespot
/// would skip through the whole list, refused each time, and a pause doesn't stop it while it
/// loads: the reply says so, and librespot exits for its launcher to start it again, idle.
async fn wait_playing(refused: usize) -> Result<(), Fail> {
    for _ in 0..50 {
        if crate::status_file::playing() {
            break;
        }
        if librespot::core::audio_key::REFUSED.load(Ordering::Relaxed) != refused {
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(500)).await; // the reply out first
                std::process::exit(1);
            });
            return Err(Fail(
                Status::Refused,
                format!(
                    "{}. {}",
                    tr("Spotify refused this account"),
                    tr("Its tracks can't play on the Q2")
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Whether the firmware lists `word` among its card-app features.
fn caps(word: &str) -> bool {
    std::fs::read_to_string("/tmp/q2-addon.caps")
        .is_ok_and(|c| c.split_ascii_whitespace().any(|w| w == word))
}

/// One of the built-in browser's rows, from `op`'s reply, in the card-app kinds.
fn card_row(op: &str, r: Row) -> Row {
    let at = r.position.map(|p| p.to_string()).unwrap_or_default();
    let (kind, uri, context, hold): (&'static str, &str, String, &'static str) = match r.kind {
        "album" | "artist" => ("list", r.kind, r.uri.clone(), ""),
        "playlist" => ("list", "playlist", r.uri.clone(), "download"),
        "collection" => ("list", "collection", r.uri.clone(), ""),
        "job" => {
            return Row {
                title: r.context.clone(),
                subtitle: format!("{} · {}", r.title, r.subtitle),
                ..item("list", "jobmenu", r.uri, "", "")
            };
        }
        "track" => match op {
            "queue" => ("action", "skip", format!("{at}\t{}", r.uri), ""),
            "collection" => (
                "action",
                "playcollection",
                format!("{}\t{at}", r.context),
                "",
            ),
            "downloaded" => ("action", "playdownload", r.uri.clone(), ""),
            _ if r.context.is_empty() => ("action", "play", r.uri.clone(), "enqueue"),
            _ => (
                "action",
                "play",
                format!("{}\t{at}\t{}", r.context, r.uri),
                "enqueue",
            ),
        },
        "setting" if r.uri == "shuffle" => {
            let on = r.title == "on";
            return Row {
                subtitle: if on { "on" } else { "off" }.into(),
                ..item(
                    "switch",
                    "shuffle",
                    if on { "off" } else { "on" }.into(),
                    "Shuffle",
                    "",
                )
            };
        }
        "setting" => {
            let (shown, next) = match r.title.as_str() {
                "context" => ("All", "track"),
                "track" => ("One", "off"),
                _ => ("Off", "context"),
            };
            return item("action", "repeat", next.into(), "Repeat", shown);
        }
        _ => ("info", "", String::new(), ""),
    };
    Row {
        kind,
        uri: uri.into(),
        context,
        hold,
        position: None,
        ..r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_in_card_kinds() {
        let track = Row {
            title: "Song".into(),
            ..row(
                "track",
                "spotify:track:t".into(),
                "spotify:album:a",
                Some(3),
            )
        };
        let r = card_row("album", track.clone());
        assert_eq!(
            (
                r.kind,
                r.uri.as_str(),
                r.context.as_str(),
                r.hold,
                r.position,
                r.title.as_str()
            ),
            (
                "action",
                "play",
                "spotify:album:a\t3\tspotify:track:t",
                "enqueue",
                None,
                "Song"
            )
        );
        let r = card_row("queue", track.clone());
        assert_eq!(
            (r.uri.as_str(), r.context.as_str(), r.hold),
            ("skip", "3\tspotify:track:t", "")
        );
        let alone = card_row("artist", row("track", "spotify:track:t".into(), "", None));
        assert_eq!(
            (alone.uri.as_str(), alone.context.as_str()),
            ("play", "spotify:track:t")
        );
        let r = card_row(
            "playlists",
            row("playlist", "spotify:playlist:p".into(), "", Some(0)),
        );
        assert_eq!(
            (
                r.kind,
                r.uri.as_str(),
                r.context.as_str(),
                r.hold,
                r.position
            ),
            ("list", "playlist", "spotify:playlist:p", "download", None)
        );
        let shuffle = Row {
            title: "on".into(),
            ..row("setting", "shuffle".into(), "", None)
        };
        let r = card_row("settings", shuffle);
        assert_eq!(
            (r.kind, r.context.as_str(), r.subtitle.as_str()),
            ("switch", "off", "on")
        );
        // the hold op goes out in position's field, escaped as any field
        let out = String::from_utf8(encode(
            "7",
            Ok(Page {
                rows: vec![card_row("album", track)],
                ..Default::default()
            }),
        ))
        .unwrap();
        assert!(
            out.ends_with("action\tplay\tSong\t\tspotify:album:a%093%09spotify:track:t\tenqueue\n")
        );
    }
}
