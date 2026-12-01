//! 👍 and 👎 on a digest message, as feedback on whether it was worth reading (`[digest]
//! votes`). The bot puts both under each digest message as buttons, keeps which message showed
//! which entries (`digest-messages.json` in the store, a month), and builds the admins'
//! overview (`!radar votes [days]`) from the reactions the server has at that moment: counts
//! per message, never who. Nothing changes by votes: no threshold, source or filter.
//!
//! A reaction is on a whole message, and a digest message lists up to fifteen entries: a vote
//! is for the message as a whole, and for its entry only where it has one.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use mxbot_common::matrix_sdk::ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId,
};
use mxbot_common::matrix_sdk::Client;
use mxbot_common::persist::{IfDamaged, JsonFile, NotSaved};
use mxbot_common::reaction;
use mxbot_common::send::{self, SendKey, Target};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::geo::score_color;

/// The two buttons, in this order.
pub(crate) const UP: &str = "👍";
pub(crate) const DOWN: &str = "👎";
/// The file in the store directory.
pub(crate) const FILE: &str = "digest-messages.json";
/// How long a digest message is kept for the overview.
pub(crate) const KEEP_DAYS: i64 = 30;
/// The overview's days without an argument, and at most.
const DAYS: u32 = 7;
const MAX_DAYS: u32 = 30;

/// The digest messages of the last [`KEEP_DAYS`].
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Posted {
    #[serde(default)]
    pub(crate) messages: Vec<DigestMessage>,
}

/// One message of a digest and where it went.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct DigestMessage {
    /// The key of its transaction IDs (the slot and its items).
    pub(crate) key: String,
    /// The digest's time (`2026-12-01 08:00`, local, as the slot names it).
    pub(crate) slot: String,
    /// Its part of the digest (`1/2`), when the digest was more than one message.
    #[serde(default)]
    pub(crate) part: Option<String>,
    /// When it first went out (unix seconds).
    pub(crate) posted_at: i64,
    /// Its event in each room it reached.
    pub(crate) copies: Vec<Copy>,
    /// The entries it showed, with the bot's rating then.
    pub(crate) entries: Vec<Entry>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Copy {
    pub(crate) room: OwnedRoomId,
    pub(crate) event: OwnedEventId,
}

/// An entry as the digest showed it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub(crate) title: String,
    pub(crate) score: i32,
    pub(crate) max_score: i32,
    pub(crate) sources: usize,
}

/// The votes on digest messages; switched off, nothing (the digest as before).
#[derive(Clone)]
pub(crate) struct Votes(Option<JsonFile<Posted>>);

impl Votes {
    /// `[digest] votes`: on, the record in `store_dir`.
    pub(crate) async fn open(store_dir: &Path, on: bool) -> Result<Self> {
        if !on {
            return Ok(Self(None));
        }
        let file = JsonFile::open(store_dir.join(FILE), IfDamaged::Quarantine).await?;
        Ok(Self(Some(file)))
    }

    pub(crate) fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// A digest message reached `sent` (room, event): remember it with its entries, then put
    /// the two buttons under each copy (under `key`'s part `votes`, so the same message posted
    /// again gets the same buttons). Best effort: a button that cannot be added is logged, and
    /// a vote counts without it.
    pub(crate) async fn posted(
        &self,
        client: &Client,
        message: DigestMessage,
        sent: &[(OwnedRoomId, OwnedEventId)],
    ) {
        let Some(file) = &self.0 else {
            return;
        };
        if sent.is_empty() {
            return;
        }
        let key = SendKey::made(message.key.clone()).part("votes");
        let copies: Vec<Copy> = sent
            .iter()
            .map(|(room, event)| Copy {
                room: room.clone(),
                event: event.clone(),
            })
            .collect();
        let keep_after = message.posted_at - KEEP_DAYS * 86_400;
        file.change(|posted| {
            posted.messages.retain(|m| m.posted_at >= keep_after);
            match posted.messages.iter_mut().find(|m| m.key == message.key) {
                Some(known) => {
                    for copy in copies {
                        if !known.copies.contains(&copy) {
                            known.copies.push(copy);
                        }
                    }
                }
                None => posted.messages.push(DigestMessage { copies, ..message }),
            }
        })
        .await
        .unwrap_or_else(NotSaved::logged);
        for (room_id, event) in sent {
            let Some(room) = client.get_room(room_id) else {
                continue;
            };
            // a button that could not be added is logged there
            reaction::seed(&room, event, &[UP, DOWN], &key).await;
        }
    }

    /// The admins' overview (`!radar votes [days]`): the digest messages of the last `days`
    /// (default 7, at most 30), newest first, those with votes with their entries and the
    /// bot's rating, the rest counted; the votes as the server has them now.
    pub(crate) async fn overview(&self, client: &Client, args: &str, now: i64) -> String {
        let Some(file) = &self.0 else {
            return String::new();
        };
        let days = args
            .split_whitespace()
            .next()
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(DAYS)
            .clamp(1, MAX_DAYS);
        let since = now - i64::from(days) * 86_400;
        let mut messages: Vec<DigestMessage> = file.read(|posted| {
            posted
                .messages
                .iter()
                .filter(|m| m.posted_at >= since)
                .cloned()
                .collect()
        });
        if messages.is_empty() {
            return format!("🗳️ No digest in the last {days} days.");
        }
        // newest digest first, its parts in order
        messages.sort_by(|a, b| {
            b.slot
                .cmp(&a.slot)
                .then_with(|| a.part.cmp(&b.part))
                .then_with(|| b.posted_at.cmp(&a.posted_at))
        });
        let mut blocks = Vec::new();
        let mut without = 0;
        for message in &messages {
            let head = format!("📡 {}", when(message));
            match read(client, message).await {
                Read::Votes(votes) if votes.up + votes.down == 0 && votes.unreadable == 0 => {
                    without += 1;
                }
                Read::Votes(votes) => {
                    let mut lines = vec![format!(
                        "{head} · {UP} {} · {DOWN} {}{}",
                        votes.up,
                        votes.down,
                        if votes.unreadable > 0 {
                            format!(" · 🔒 {} unreadable", votes.unreadable)
                        } else {
                            String::new()
                        }
                    )];
                    lines.extend(message.entries.iter().map(entry_line));
                    blocks.push(lines.join("\n"));
                }
                Read::Deleted => blocks.push(format!("{head} · 🗑️ Deleted")),
                Read::Unsure => {
                    blocks.push(format!("{head} · ⚠️ Votes could not be read just now"))
                }
            }
        }
        let mut out = vec![format!("🗳️ Digest votes, last {days} days")];
        out.extend(blocks);
        if without > 0 {
            out.push(format!("📭 Without votes: {without} digest message(s)"));
        }
        out.join("\n\n")
    }
}

/// A message's slot as the overview names it: `Tue 01 Dec 08:00`, and its part.
fn when(message: &DigestMessage) -> String {
    let slot = chrono::NaiveDateTime::parse_from_str(&message.slot, "%Y-%m-%d %H:%M")
        .map(|at| at.format("%a %d %b %H:%M").to_string())
        .unwrap_or_else(|_| message.slot.clone());
    match &message.part {
        Some(part) => format!("{slot} ({part})"),
        None => slot,
    }
}

/// An entry with the bot's rating: `🟠 ⭐ 4/5 · 👥 2 · <title>`.
fn entry_line(entry: &Entry) -> String {
    let mut parts = vec![score_color(entry.score).to_owned()];
    if entry.max_score > 0 {
        parts[0] = format!("{} ⭐ {}/{}", parts[0], entry.score, entry.max_score);
    }
    if entry.sources > 1 {
        parts.push(format!("👥 {}", entry.sources));
    }
    parts.push(entry.title.clone());
    parts.join(" · ")
}

/// The votes on a digest message, over its copies.
#[derive(Debug, Default, PartialEq)]
struct Counted {
    up: usize,
    down: usize,
    /// Reactions that could not be decrypted.
    unreadable: usize,
}

#[derive(Debug, PartialEq)]
enum Read {
    Votes(Counted),
    /// Taken away in every room (or in no room the bot is in any more).
    Deleted,
    /// The server could not say.
    Unsure,
}

/// The votes on `message` as the server has them now: each person's latest 👍 or 👎 over all
/// its copies (a reaction taken back is not there; the bot's own buttons do not count). Not
/// who: only the counts leave here.
async fn read(client: &Client, message: &DigestMessage) -> Read {
    let mut latest: BTreeMap<OwnedUserId, (MilliSecondsSinceUnixEpoch, bool)> = BTreeMap::new();
    let mut there = 0;
    let mut unreadable = 0;
    for copy in &message.copies {
        let Some(room) = client.get_room(&copy.room) else {
            continue;
        };
        match send::target(&room, &copy.event).await {
            Target::There { .. } => {}
            Target::Gone => continue,
            Target::Unsure(e) => {
                warn!("Digest votes: whether a digest message is there is unknown: {e}");
                return Read::Unsure;
            }
        }
        let collected = match reaction::collect(&room, &copy.event).await {
            Ok(collected) => collected,
            Err(e) => {
                warn!("Digest votes: could not read a digest message's reactions: {e}");
                return Read::Unsure;
            }
        };
        there += 1;
        unreadable += collected.undecryptable;
        let votes = collected.latest_per_sender(|key| reaction::is_one_of(key, &[UP, DOWN]));
        for (sender, tap) in votes {
            let up = reaction::is_one_of(&tap.key, &[UP]);
            match latest.get(&sender) {
                Some((at, _)) if *at >= tap.at => {}
                _ => {
                    latest.insert(sender, (tap.at, up));
                }
            }
        }
    }
    if there == 0 {
        return Read::Deleted;
    }
    let up = latest.values().filter(|(_, up)| *up).count();
    Read::Votes(Counted {
        up,
        down: latest.len() - up,
        unreadable,
    })
}
