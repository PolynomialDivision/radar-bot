//! Posting, editing and formatting warning messages.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use mxbot_common::{
    format::{Message, Notify},
    live::{self, Edited, Live, Purpose, Shown, View},
    matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedTransactionId, RoomId},
    matrix_sdk::{Client, Room},
    outbox::{memory::MemoryStore, Outbox, Policy},
    send::{self, SendKey},
    Bot,
};
use tracing::{error, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DwdEditResult {
    Ok,
    MissingOriginal,
    Failed,
}

pub(super) fn format_rfc3339_validity(start: Option<&str>, end: Option<&str>) -> Option<String> {
    let start = start
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&chrono::Local));
    let end = end
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&chrono::Local));

    match (start, end) {
        (Some(start), Some(end)) if start.date_naive() == end.date_naive() => Some(format!(
            "{}-{}",
            start.format("%a, %d %b %H:%M"),
            end.format("%H:%M")
        )),
        (Some(start), Some(end)) => Some(format!(
            "{} - {}",
            start.format("%a, %d %b %H:%M"),
            end.format("%a, %d %b %H:%M")
        )),
        (Some(start), None) => Some(format!("from {}", start.format("%a, %d %b %H:%M"))),
        (None, Some(end)) => Some(format!("until {}", end.format("%a, %d %b %H:%M"))),
        (None, None) => None,
    }
}

pub(super) fn concise_sentences(text: &str, max_sentences: usize) -> Option<String> {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if text.is_empty() {
        return None;
    }

    let mut sentences = Vec::new();
    let mut start = 0usize;
    for (idx, ch) in text.char_indices() {
        if matches!(ch, '.' | '!' | '?') {
            let mut end = idx + ch.len_utf8();
            while end < text.len() {
                let Some(next) = text[end..].chars().next() else {
                    break;
                };
                if matches!(next, ')' | ']' | '}' | '"' | '\'' | '”' | '“' | '’' | '‘') {
                    end += next.len_utf8();
                } else {
                    break;
                }
            }
            let sentence = text[start..end].trim();
            if !sentence.is_empty() && !sentences.contains(&sentence) {
                sentences.push(sentence);
            }
            start = end;
            if sentences.len() >= max_sentences {
                break;
            }
        }
    }

    if sentences.is_empty() {
        Some(text)
    } else {
        Some(sentences.join(" "))
    }
}

/// Where warnings go: the bot's broadcast rooms, or a recorder in tests.
pub(crate) trait AlertRooms: Sync {
    /// Posts to every room with transaction IDs from `alert_key`; in a room that `reply_to`
    /// names an event of, as a reply to it. Returns `(all_ok, room_id → event_id)`.
    fn post(
        &self,
        alert_key: &str,
        plain: &str,
        html: &str,
        reply_to: &HashMap<String, String>,
    ) -> impl std::future::Future<Output = (bool, HashMap<String, String>)> + Send;

    /// Edits the messages of the warning `id` that `event_ids_json` (room_id → event_id) names.
    fn edit(
        &self,
        id: &str,
        event_ids_json: &str,
        plain: &str,
        html: &str,
    ) -> impl std::future::Future<Output = DwdEditResult> + Send;

    /// Posts without a transaction key (the all-clear of a warning without stored events).
    fn post_untracked(
        &self,
        plain: &str,
        html: &str,
    ) -> impl std::future::Future<Output = bool> + Send;
}

/// The bot's broadcast rooms, and its warnings there that it edits in place.
#[derive(Clone)]
pub(crate) struct Rooms {
    pub bot: Bot,
    pub warnings: Warnings,
}

impl Rooms {
    pub(crate) fn new(bot: Bot) -> Self {
        let warnings = Wanted::live(bot.client.clone());
        Self { bot, warnings }
    }

    fn broadcast_rooms(&self) -> Vec<Room> {
        self.bot.broadcast_rooms()
    }
}

impl AlertRooms for Rooms {
    async fn post(
        &self,
        alert_key: &str,
        plain: &str,
        html: &str,
        reply_to: &HashMap<String, String>,
    ) -> (bool, HashMap<String, String>) {
        let mut event_ids: HashMap<String, String> = HashMap::new();
        let mut all_ok = true;
        for room in self.broadcast_rooms() {
            let txn_id = stable_alert_transaction_id(alert_key, room.room_id().as_str());
            let original = reply_to
                .get(room.room_id().as_str())
                .and_then(|id| id.parse::<OwnedEventId>().ok());
            let content = alert_content(plain, html, original);
            // retried with the same transaction ID: a lost answer posts no second alert
            match send::post(&room, &content, &SendKey::stored(txn_id)).await {
                Ok(event_id) => {
                    event_ids.insert(room.room_id().to_string(), event_id.to_string());
                }
                Err(e) => {
                    error!("Failed to post alert message to {}: {e}", room.room_id());
                    all_ok = false;
                }
            }
        }
        (all_ok, event_ids)
    }

    async fn edit(
        &self,
        id: &str,
        event_ids_json: &str,
        new_plain: &str,
        new_html: &str,
    ) -> DwdEditResult {
        let rooms = self.broadcast_rooms();
        edit_in_rooms(
            &self.warnings,
            &rooms,
            id,
            event_ids_json,
            new_plain,
            new_html,
        )
        .await
    }

    async fn post_untracked(&self, plain: &str, html: &str) -> bool {
        crate::post_to_rooms(&self.bot, plain, html).await
    }
}

/// The warnings the bot edits in place ([`live`]): an edit goes through it, in order per
/// room, not at all when the message shows its text already, with the transaction ID of its
/// text as before. Nothing on disk: the bot asks for an edit again on its next poll until it
/// went out.
pub(crate) type Warnings = Live<Wanted, MemoryStore>;

/// What each warning is to show where (set with each edit), in memory.
#[derive(Clone, Default)]
pub(crate) struct Wanted(Arc<Mutex<HashMap<String, Edit>>>);

struct Edit {
    events: Vec<(OwnedRoomId, OwnedEventId)>,
    plain: String,
    html: String,
}

impl Wanted {
    fn set(&self, id: &str, edit: Edit) {
        self.0.lock().expect("wanted").insert(id.to_owned(), edit);
    }

    fn forget(&self, id: &str) {
        self.0.lock().expect("wanted").remove(id);
    }
}

impl live::Source for Wanted {
    async fn shown(&self) -> Vec<Shown> {
        let wanted = self.0.lock().expect("wanted");
        wanted
            .iter()
            .flat_map(|(id, edit)| {
                edit.events
                    .iter()
                    .map(|(room, event)| Shown::new(id.clone(), room, event))
            })
            .collect()
    }

    async fn render(&self, id: &str, room: &RoomId, purpose: Purpose) -> Option<View> {
        // the bot posts its warnings itself; only edits go through here
        if purpose == Purpose::Post {
            return None;
        }
        let wanted = self.0.lock().expect("wanted");
        let edit = wanted.get(id)?;
        let (_, event) = edit.events.iter().find(|(r, _)| r == room)?;
        let key = SendKey::stored(edit_transaction_id(room.as_str(), event, &edit.plain));
        // a warning notified nobody, nor does its edit
        Some(
            View::new(Message::html(&edit.plain, &edit.html))
                .notify(Notify::Everyone)
                .edit_key(key),
        )
    }

    async fn posted(&self, _id: &str, _room: &RoomId, _event: &EventId) {}
}

impl Wanted {
    /// The warnings' edits, tried once per poll (the poll is the retry).
    pub(crate) fn live(client: Client) -> Warnings {
        let policy = Policy {
            max_attempts: Some(1),
            forget_done: true,
            ..Policy::default()
        };
        Live::new(
            client,
            Wanted::default(),
            Outbox::new("warning edits", MemoryStore::default()).with_policy(policy),
        )
    }
}

/// Edit the messages of the warning `id` that `event_ids_json` (room_id → event_id) names, in
/// those of `rooms`, to `new_plain`/`new_html`.
pub(crate) async fn edit_in_rooms(
    warnings: &Warnings,
    rooms: &[Room],
    id: &str,
    event_ids_json: &str,
    new_plain: &str,
    new_html: &str,
) -> DwdEditResult {
    let map: HashMap<String, String> = match serde_json::from_str(event_ids_json) {
        Ok(m) => m,
        Err(e) => {
            warn!("Could not parse alert event_ids_json for edit: {e}");
            return DwdEditResult::Failed;
        }
    };

    let mut all_ok = true;
    let mut events = Vec::new();
    for room in rooms {
        let Some(event_id_str) = map.get(room.room_id().as_str()) else {
            continue;
        };
        match event_id_str.parse::<OwnedEventId>() {
            Ok(event) => events.push((room.room_id().to_owned(), event)),
            Err(e) => {
                warn!("Invalid event ID {event_id_str} for alert edit: {e}");
                all_ok = false;
            }
        }
    }
    let edit = Edit {
        events,
        plain: new_plain.to_owned(),
        html: new_html.to_owned(),
    };
    warnings.source().set(id, edit);
    let mut missing_original = false;
    match warnings.update_everywhere(id).await {
        Ok(edited) => {
            for (room_id, edited) in &edited {
                match edited {
                    Edited::Out => {}
                    Edited::Gone => {
                        error!("Failed to edit alert message in {room_id}: it is not there");
                        all_ok = false;
                        missing_original = true;
                    }
                    Edited::Waiting | Edited::GivenUp => {
                        error!("Failed to edit alert message in {room_id}");
                        all_ok = false;
                    }
                }
            }
            // nothing waits: the next poll asks again with what it wants then
            if !edited.iter().any(|(_, e)| *e == Edited::Waiting) {
                warnings.source().forget(id);
            }
        }
        Err(e) => {
            error!("Failed to edit alert messages: {e:#}");
            all_ok = false;
        }
    }
    if all_ok {
        DwdEditResult::Ok
    } else if missing_original {
        DwdEditResult::MissingOriginal
    } else {
        DwdEditResult::Failed
    }
}

/// Returns `(all_ok, room_id_str → event_id_str)`.
/// Collects event IDs from all rooms so they can be stored for future edits.
pub(super) async fn post_alert_to_rooms(
    client: &impl AlertRooms,
    alert_key: &str,
    plain: &str,
    html: &str,
) -> (bool, HashMap<String, String>) {
    client.post(alert_key, plain, html, &HashMap::new()).await
}

/// A warning message; with `original`, an answer to the warning it follows up. The text is
/// the bot's HTML with the sources' words escaped; it notifies nobody.
pub(super) fn alert_content(plain: &str, html: &str, original: Option<OwnedEventId>) -> Message {
    let message = Message::html(plain, html);
    match original {
        Some(original) => message.reply_to(&original),
        None => message,
    }
}

/// The edit of the warning `event_id` to `plain`/`html` (it notified nobody, nor does the edit):
/// what [`Wanted`] renders, as it goes out.
#[cfg(test)]
pub(super) fn alert_edit(plain: &str, html: &str, event_id: OwnedEventId) -> Message {
    Message::html(plain, html).edit(&event_id, Notify::Everyone)
}

pub(super) fn stable_alert_transaction_id(alert_key: &str, room_id: &str) -> OwnedTransactionId {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in alert_key
        .as_bytes()
        .iter()
        .chain(b"|".iter())
        .chain(room_id.as_bytes().iter())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    OwnedTransactionId::from(format!("radar-alert-{hash:016x}"))
}

/// Edit the original alert message in each room.
/// `event_ids_json` is a JSON object mapping room_id strings to event_id strings.
/// Returns whether all edits succeeded, failed transiently, or likely targeted
/// messages that are gone from the room.
pub(super) async fn edit_alert_message_in_rooms(
    client: &impl AlertRooms,
    id: &str,
    event_ids_json: &str,
    new_plain: &str,
    new_html: &str,
) -> DwdEditResult {
    client.edit(id, event_ids_json, new_plain, new_html).await
}

/// One edit of one message in one room, with this text: its transaction ID.
fn edit_transaction_id(room_id: &str, event_id: &EventId, plain: &str) -> OwnedTransactionId {
    let key = format!("edit|{event_id}|{plain}");
    let id = stable_alert_transaction_id(&key, room_id);
    OwnedTransactionId::from(id.as_str().replacen("radar-alert-", "radar-edit-", 1))
}

/// Append an all-clear notice to the original warning content.
/// The `<hr>` separator is well-supported in Matrix HTML clients.
pub(super) fn append_allclear_to_warning(
    original_plain: &str,
    original_html: &str,
) -> (String, String) {
    let time = chrono::Local::now().format("%H:%M").to_string();
    let new_plain =
        format!("{original_plain}\n\n---\n✅ Entwarnung ({time}): Diese Warnung gilt nicht mehr.");
    let new_html = format!(
        "{original_html}<hr><em>✅ Entwarnung ({time}): Diese Warnung gilt nicht mehr.</em>"
    );
    (new_plain, new_html)
}

pub(super) fn format_alert(
    source: &str,
    event: &str,
    description: &str,
    link: Option<&str>,
) -> (String, String) {
    let link_plain = link.map(|l| format!("\n🔗 {l}")).unwrap_or_default();
    let link_html = link
        .map(|l| {
            let escaped = alert_html_escape(l);
            format!("<br>🔗 <a href=\"{escaped}\">{escaped}</a>")
        })
        .unwrap_or_default();
    let event_html = alert_html_escape(event);
    let description_html = alert_html_escape(description).replace('\n', "<br>");
    let source_html = alert_html_escape(source);

    let plain = format!("🚨 {event}\n{description}{link_plain}\n📰 Source: {source}");
    let html = format!(
        "<b>🚨 {event_html}</b><br>{description_html}{link_html}<br><em>📰 Source: {source_html}</em>"
    );
    (plain, html)
}

pub(super) fn alert_html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
