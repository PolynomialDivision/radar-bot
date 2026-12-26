//! The digest in the rooms and the votes on it, against the mock homeserver: what it posts,
//! the buttons under it, and the admins' overview built from the reactions the server has.

use super::*;
use crate::digest::{digest_job, post_digest};
use crate::votes::Votes;
use mxbot_common::{
    matrix_sdk::ruma::{event_id, EventId, RoomId, TransactionId, UserId},
    schedule::{Outcome, Slot},
    testing::{
        matrix_error, quick_retries, security,
        wiremock::{self, matchers::path_regex, Mock, ResponseTemplate},
        Homeserver, BOT_USER,
    },
};
use serde_json::{json, Value};
use std::sync::Mutex;

const HOUSE: &str = "!house:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";
const BOB: &str = "@bob:example.org";
const CAROL: &str = "@carol:example.org";

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// Others' reactions on the bot's messages as `/relations` answers them (the newest first):
/// (target, sender, key), each given after the one before.
#[derive(Clone, Default)]
struct Taps(Arc<Mutex<Vec<(String, String, String)>>>);

impl Taps {
    fn give(&self, target: &str, sender: &str, key: &str) {
        self.0
            .lock()
            .unwrap()
            .push((target.to_owned(), sender.to_owned(), key.to_owned()));
    }

    /// `sender` takes back their `key` on `target` (a redaction: the server lists it no more).
    fn take_back(&self, target: &str, sender: &str, key: &str) {
        self.0
            .lock()
            .unwrap()
            .retain(|(t, s, k)| !(t == target && s == sender && k == key));
    }
}

impl wiremock::Respond for Taps {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        let path = request.url.path().replace("%24", "$");
        let mut chunk: Vec<(i64, Value)> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, (target, ..))| path.contains(&format!("/relations/{target}/")))
            .map(|(n, (target, sender, key))| {
                let at = 1_795_000_000_000 + n as i64 * 1000;
                let event = json!({
                    "type": "m.reaction", "event_id": format!("$tap-{n}"),
                    "room_id": HOUSE, "sender": sender, "origin_server_ts": at,
                    "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}},
                });
                (at, event)
            })
            .collect();
        chunk.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        ResponseTemplate::new(200)
            .set_body_json(json!({"chunk": chunk.into_iter().map(|(_, e)| e).collect::<Vec<_>>()}))
    }
}

/// The bot in two rooms and an admin's direct chat, with an item store, as `main` starts it,
/// the digest votes on or off.
struct Bench {
    server: Homeserver,
    bot: Bot,
    db: Db,
    votes: Votes,
    inbound: mxbot_common::dispatch::Inbound,
    taps: Taps,
    store: PathBuf,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

async fn bench(votes: bool) -> Bench {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("radar-votes-{}", TransactionId::new()));
    let bot = server
        .start_bot(
            &store,
            &security(
                "admin_users = [\"@admin:example.org\"]\nallowed_rooms = \"all\"\n[admin_dm]\nrequire_encryption = false",
            ),
        )
        .await
        .unwrap();
    server.join(&bot, room(HOUSE)).await;
    server.join(&bot, room(ELSEWHERE)).await;
    server
        .admin_dm(&bot, room(ADMIN_DM), &UserId::parse(ADMIN).unwrap())
        .await;
    server.accept_sends().await;
    server.serves_what_it_made().await;
    let taps = Taps::default();
    Mock::given(path_regex(r"/relations/[^/]+/m\.annotation"))
        .respond_with(taps.clone())
        .mount(server.server().server())
        .await;
    let db = Db::open(&store.join("items.db")).unwrap();
    let votes = Votes::open(&store, votes).await.unwrap();
    let inbound = inbound(
        &bot,
        db.clone(),
        Arc::new(Vec::new()),
        store.clone(),
        votes.clone(),
        db.shares(None),
    )
    .start()
    .await
    .unwrap();
    Bench {
        server,
        bot,
        db,
        votes,
        inbound,
        taps,
        store,
    }
}

/// The digest slot at 08:00 (Berlin) of `date`.
fn slot(date: &str) -> Slot {
    digest_job(mxbot_common::clock::Zone::DEFAULT, &["08:00".to_owned()])
        .unwrap()
        .latest(format!("{date}T09:00:00Z").parse().unwrap())
        .unwrap()
}

/// An item queued for the next digest.
async fn queue(db: &Db, guid: &str, title: &str, score: i32) {
    db.insert_queued(&FeedItem {
        guid: guid.to_owned(),
        source_name: "Local Police".to_owned(),
        title: title.to_owned(),
        link: Some(format!("https://example.com/{guid}")),
        score,
        max_score: 5,
        distance_meters: Some(433.0),
        location_label: Some("Yourstreet".to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
}

const FIRE: &str = "Brand in der Yourstreet";
const PLAY: &str = "Spielstraße in der Yourstreet geplant";

impl Bench {
    /// The digest of `slot`, as the digest job runs it (threshold 3).
    async fn digest(&self, slot: &Slot) -> Outcome {
        post_digest(
            &self.bot,
            &self.db,
            &self.votes,
            &crate::links::Links::default(),
            &self.db.shares(None),
            mxbot_common::clock::Zone::DEFAULT,
            slot,
            3,
            2,
            24,
        )
        .await
    }

    /// The two entries queued and the digest of 1 December posted; its event in the house room
    /// and in the other room (what the bot's buttons are under).
    async fn posted(&self) -> (String, String) {
        queue(&self.db, "a", FIRE, 4).await;
        queue(&self.db, "b", PLAY, 3).await;
        assert_eq!(self.digest(&slot("2026-12-01")).await, Outcome::Done);
        (self.digest_in(HOUSE).await, self.digest_in(ELSEWHERE).await)
    }

    /// The event the bot's first button in `room` is under.
    async fn digest_in(&self, room: &str) -> String {
        self.server
            .sent()
            .await
            .iter()
            .find(|s| s.event_type == "m.reaction" && s.room.as_str() == room)
            .and_then(|s| s.relates_to())
            .expect("a button in the room")
            .to_owned()
    }

    /// The overview as `!radar votes` gives it.
    async fn overview(&self, args: &str) -> String {
        self.votes
            .overview(&self.bot.client, args, chrono::Utc::now().timestamp())
            .await
    }

    /// What the bot answers `text` from `sender` in the house room (event `id`).
    async fn ask(&self, sender: &str, text: &str, id: &EventId) -> Vec<String> {
        let before = self.server.sent().await.len();
        self.server
            .deliver(
                &self.bot.client,
                &self.inbound,
                room(HOUSE),
                [
                    mxbot_common::testing::events(room(HOUSE), &UserId::parse(sender).unwrap())
                        .text_msg(text)
                        .event_id(id)
                        .into_raw_sync(),
                ],
            )
            .await;
        self.server.settle().await;
        self.server.sent().await[before..]
            .iter()
            .map(|s| s.body().to_owned())
            .collect()
    }

    /// The bot as after a restart: its votes opened anew on the same store (what it knows of
    /// its digest messages is on disk; it receives no reaction meanwhile).
    async fn restart(&mut self) {
        self.votes = Votes::open(&self.store, true).await.unwrap();
    }

    fn record(&self) -> String {
        std::fs::read_to_string(self.store.join(crate::votes::FILE)).unwrap_or_default()
    }
}

/// `event` in `room`, a message of the bot's, as the server shows it.
async fn there(server: &Homeserver, room: &str, event: &str) {
    let id = event.trim_start_matches('$');
    Mock::given(path_regex(format!(r"/rooms/[^/]+/event/(%24|\$){id}$")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "type": "m.room.message", "event_id": event, "room_id": room, "sender": BOT_USER,
            "origin_server_ts": 1_795_000_000_000u64,
            "content": {"msgtype": "m.text", "body": "📡 Digest"},
        })))
        .with_priority(1)
        .mount(server.server().server())
        .await;
}

/// `event` in `room` as the server shows it once someone deleted it.
async fn deleted(server: &Homeserver, room: &str, event: &str) {
    let id = event.trim_start_matches('$');
    Mock::given(path_regex(format!(r"/rooms/[^/]+/event/(%24|\$){id}$")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "type": "m.room.message", "event_id": event, "room_id": room, "sender": BOT_USER,
            "origin_server_ts": 1_795_000_000_000u64, "content": {},
            "unsigned": {"redacted_because": {
                "type": "m.room.redaction", "redacts": event, "sender": ADMIN,
                "event_id": format!("{event}-gone"), "origin_server_ts": 1_795_000_001_000u64,
                "content": {"redacts": event},
            }},
        })))
        .with_priority(1)
        .mount(server.server().server())
        .await;
}

const USAGE: &str = "🔍 !radar vergleich [Tage] · !radar korpus <Wörter>";

/// Switched off, as before: a digest is one message per broadcast room (not the admin's
/// direct chat), `m.text` with HTML, no relation, nothing under it; its items are posted;
/// nothing is remembered, and `!radar votes` is no command.
#[tokio::test]
async fn switched_off_a_digest_is_one_message_in_each_room_with_nothing_under_it() {
    let bench = bench(false).await;
    queue(&bench.db, "a", FIRE, 4).await;
    queue(&bench.db, "b", PLAY, 3).await;
    queue(&bench.db, "c", "Too far away", 1).await;

    let outcome = bench.digest(&slot("2026-12-01")).await;

    assert_eq!(outcome, Outcome::Done);
    let sent = bench.server.sent().await;
    let rooms: Vec<&str> = sent.iter().map(|s| s.room.as_str()).collect();
    assert_eq!(rooms.len(), 2, "{sent:?}");
    assert!(
        rooms.contains(&HOUSE) && rooms.contains(&ELSEWHERE),
        "{rooms:?}"
    );
    for message in &sent {
        assert_eq!(message.event_type, "m.room.message");
        assert_eq!(message.content["msgtype"], "m.text");
        assert!(
            message.first_line().starts_with("📡 Digest · "),
            "{message:?}"
        );
        assert!(message.body().contains(FIRE));
        assert!(message.body().contains(PLAY));
        assert!(!message.body().contains("Too far away"));
        assert_eq!(message.content["format"], "org.matrix.custom.html");
        assert_eq!(message.rel_type(), None);
        assert_eq!(message.content["m.mentions"], json!({}));
    }
    assert!(bench.db.take_for_digest(3).await.unwrap().is_empty());
    assert_eq!(bench.db.list_recent_posted(3_600).await.unwrap().len(), 2);
    // nothing new: no digest, nothing sent
    assert_eq!(bench.digest(&slot("2026-12-02")).await, Outcome::Skipped);
    assert_eq!(bench.server.sent().await.len(), 2);
    assert!(!bench.store.join(crate::votes::FILE).exists());
    assert_eq!(
        bench.ask(ADMIN, "!radar votes", event_id!("$votes")).await,
        [USAGE]
    );
    assert!(bench.server.requests_to("/relations/").await.is_empty());
}

/// On: the digest reads as before, with 👍 and 👎 from the bot under it in each room, and the
/// bot remembers which message showed which entries (no person in it).
#[tokio::test]
async fn a_digest_message_gets_both_buttons_and_is_remembered_with_its_entries() {
    let bench = bench(true).await;
    let (house, elsewhere) = bench.posted().await;

    let sent = bench.server.sent().await;
    let digests: Vec<_> = sent
        .iter()
        .filter(|s| s.event_type == "m.room.message")
        .collect();
    assert_eq!(digests.len(), 2, "{sent:?}");
    for message in &digests {
        assert!(message.first_line().starts_with("📡 Digest · "));
        assert!(message.body().contains(FIRE) && message.body().contains(PLAY));
        assert_eq!(message.rel_type(), None);
        assert_eq!(message.content["m.mentions"], json!({}));
    }
    for (room, digest) in [(HOUSE, &house), (ELSEWHERE, &elsewhere)] {
        let buttons: Vec<(&str, Option<&str>)> = sent
            .iter()
            .filter(|s| s.event_type == "m.reaction" && s.room.as_str() == room)
            .map(|s| (s.key().unwrap(), s.relates_to()))
            .collect();
        assert_eq!(
            buttons,
            [("👍", Some(digest.as_str())), ("👎", Some(digest.as_str()))]
        );
    }
    assert_eq!(sent.len(), 6);

    let record: Value = serde_json::from_str(&bench.record()).unwrap();
    let messages = record["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["slot"], "2026-12-01 08:00");
    assert_eq!(messages[0]["part"], Value::Null);
    assert_eq!(messages[0]["copies"].as_array().unwrap().len(), 2);
    assert_eq!(
        messages[0]["entries"],
        json!([
            {"title": FIRE, "score": 4, "max_score": 5, "sources": 1},
            {"title": PLAY, "score": 3, "max_score": 5, "sources": 1},
        ])
    );
    assert!(!bench.record().contains('@'));
}

/// Each person's 👍 or 👎 counts once over the message's copies, other reactions and the
/// bot's own buttons not at all; the overview shows counts and the bot's rating, no names.
#[tokio::test]
async fn votes_are_counted_and_the_overview_shows_no_names() {
    let bench = bench(true).await;
    let (house, elsewhere) = bench.posted().await;
    for digest in [&house, &elsewhere] {
        bench.taps.give(digest, BOT_USER, "👍");
        bench.taps.give(digest, BOT_USER, "👎");
    }
    // only the bot's buttons: no votes
    assert_eq!(
        bench.overview("").await,
        "🗳️ Digest votes, last 7 days\n\n📭 Without votes: 1 digest message(s)"
    );

    bench.taps.give(&house, ALICE, "👍");
    bench.taps.give(&house, BOB, "👍\u{fe0f}");
    bench.taps.give(&elsewhere, CAROL, "👎");
    bench.taps.give(&house, CAROL, "😂");

    let overview = bench.overview("").await;
    assert_eq!(
        overview,
        "🗳️ Digest votes, last 7 days\n\n\
         📡 Tue 01 Dec 08:00 · 👍 2 · 👎 1\n\
         🟠 ⭐ 4/5 · Brand in der Yourstreet\n\
         🟡 ⭐ 3/5 · Spielstraße in der Yourstreet geplant"
    );
    assert!(!overview.contains('@') && !overview.contains("alice"));
    assert!(!bench.record().contains('@'));
}

/// The later of a person's 👍 and 👎 is their vote (also over two rooms); a vote taken back no
/// longer counts, and an earlier one left in place counts again.
#[tokio::test]
async fn a_change_of_mind_counts_once_and_a_vote_taken_back_not_at_all() {
    let bench = bench(true).await;
    let (house, elsewhere) = bench.posted().await;
    let votes = |up: usize, down: usize| format!("📡 Tue 01 Dec 08:00 · 👍 {up} · 👎 {down}");

    bench.taps.give(&house, ALICE, "👍");
    bench.taps.give(&elsewhere, ALICE, "👎");
    bench.taps.give(&house, BOB, "👍");
    bench.taps.give(&house, BOB, "👎");
    assert!(bench.overview("").await.contains(&votes(0, 2)));

    bench.taps.take_back(&house, BOB, "👎");
    assert!(bench.overview("").await.contains(&votes(1, 1)));

    bench.taps.take_back(&elsewhere, ALICE, "👎");
    bench.taps.take_back(&house, ALICE, "👍");
    assert!(bench.overview("").await.contains(&votes(1, 0)));

    bench.taps.take_back(&house, BOB, "👍");
    assert_eq!(
        bench.overview("").await,
        "🗳️ Digest votes, last 7 days\n\n📭 Without votes: 1 digest message(s)"
    );
}

/// Votes given while the bot was away (stopped: it received none of them) count after its
/// restart: the overview asks the server, and the bot still knows its messages. The same
/// message handed over again gets no second buttons and is not remembered twice.
#[tokio::test]
async fn votes_given_while_the_bot_was_away_count_after_a_restart() {
    let mut bench = bench(true).await;
    let (house, elsewhere) = bench.posted().await;
    let message = serde_json::from_str::<crate::votes::Posted>(&bench.record())
        .unwrap()
        .messages
        .remove(0);

    bench.taps.give(&house, ALICE, "👍");
    bench.taps.give(&elsewhere, BOB, "👎");
    bench.restart().await;

    let overview = bench.overview("").await;
    assert!(
        overview.starts_with("🗳️ Digest votes, last 7 days\n\n📡 Tue 01 Dec 08:00 · 👍 1 · 👎 1\n"),
        "{overview}"
    );

    let sent: Vec<_> = message
        .copies
        .iter()
        .map(|c| (c.room.clone(), c.event.clone()))
        .collect();
    let buttons = bench.server.sent().await.len();
    bench
        .votes
        .posted(&bench.bot.client, message.clone(), &sent)
        .await;
    let again: std::collections::HashSet<String> = bench.server.sent().await[buttons..]
        .iter()
        .map(|s| format!("{}{}", s.room, s.key().unwrap_or_default()))
        .collect();
    assert_eq!(again.len(), 4, "the same four buttons tried again");
    let reactions = bench
        .server
        .requests_to("/send/m.reaction/")
        .await
        .into_iter()
        .map(|r| r.url.path().to_owned())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(reactions.len(), 4, "under the same transaction IDs");
    let record = serde_json::from_str::<crate::votes::Posted>(&bench.record()).unwrap();
    assert_eq!(record.messages, [message]);
}

/// A homeserver that does not answer while the overview is built: it says so, no zeros; back,
/// the votes are there.
#[tokio::test]
async fn with_the_homeserver_away_the_overview_says_so_instead_of_zeros() {
    quick_retries();
    let bench = bench(true).await;
    let (house, _) = bench.posted().await;
    bench.taps.give(&house, ALICE, "👍");
    let unread =
        "🗳️ Digest votes, last 7 days\n\n📡 Tue 01 Dec 08:00 · ⚠️ Votes could not be read just now";

    let away = bench.server.away().await;
    away.set(true);
    assert_eq!(bench.overview("").await, unread);
    away.set(false);

    // the message is there, its reactions cannot be read
    let relations = mxbot_common::testing::Away::default();
    Mock::given(path_regex(r"/relations/"))
        .and(relations.clone())
        .respond_with(matrix_error(502, "M_UNKNOWN"))
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    relations.set(true);
    assert_eq!(bench.overview("").await, unread);
    relations.set(false);

    assert!(bench
        .overview("")
        .await
        .contains("📡 Tue 01 Dec 08:00 · 👍 1 · 👎 0"));
}

/// A digest message someone deleted: its votes no longer count; deleted in every room, the
/// overview says so.
#[tokio::test]
async fn a_deleted_digest_message_is_shown_as_deleted() {
    let bench = bench(true).await;
    let (house, elsewhere) = bench.posted().await;
    bench.taps.give(&house, ALICE, "👍");
    bench.taps.give(&elsewhere, BOB, "👎");

    deleted(&bench.server, HOUSE, &house).await;
    assert!(bench
        .overview("")
        .await
        .contains("📡 Tue 01 Dec 08:00 · 👍 0 · 👎 1"));

    deleted(&bench.server, ELSEWHERE, &elsewhere).await;
    assert_eq!(
        bench.overview("").await,
        "🗳️ Digest votes, last 7 days\n\n📡 Tue 01 Dec 08:00 · 🗑️ Deleted"
    );
}

/// `!radar votes [days]` is the admins': the digest messages of the days asked for (7 without,
/// at most 30), newest first; a month is kept.
#[tokio::test]
async fn the_overview_is_for_admins_and_covers_the_days_asked_for() {
    let bench = bench(true).await;
    assert_eq!(
        bench.ask(ADMIN, "!radar votes", event_id!("$none")).await,
        ["🗳️ No digest in the last 7 days."]
    );
    assert_eq!(
        bench.ask(ADMIN, "!radar", event_id!("$usage")).await,
        ["🔍 !radar vergleich [Tage] · !radar korpus <Wörter> · !radar votes [days]"]
    );
    let (house, _) = bench.posted().await;
    bench.taps.give(&house, ALICE, "👎");
    assert!(bench
        .ask(ALICE, "!radar votes", event_id!("$alice"))
        .await
        .is_empty());

    // a digest of ten days ago, and one long gone
    let now = chrono::Utc::now().timestamp();
    let old = |slot: &str, days: i64, event: &str| {
        crate::votes::DigestMessage {
            key: format!("radar-bot:digest:{slot}:x"),
            slot: slot.to_owned(),
            part: Some("2/2".to_owned()),
            posted_at: now - days * 86_400,
            copies: Vec::new(),
            entries: vec![crate::votes::Entry {
                title: "Konzert im Hinterhof".to_owned(),
                score: 5,
                max_score: 5,
                sources: 2,
            }],
        }
        .with(event)
    };
    let ten = old("2026-11-21 08:00", 10, "$old-digest");
    there(&bench.server, HOUSE, "$old-digest").await;
    bench.taps.give("$old-digest", ALICE, "👍");
    bench.taps.give("$old-digest", BOB, "👎");
    bench
        .votes
        .posted(&bench.bot.client, ten.clone(), &ten.sent())
        .await;
    let long_gone = old("2026-10-01 08:00", 40, "$old-digest");
    bench
        .votes
        .posted(&bench.bot.client, long_gone.clone(), &long_gone.sent())
        .await;

    let week = bench.ask(ADMIN, "!radar votes", event_id!("$week")).await;
    assert_eq!(week.len(), 1);
    assert!(
        week[0].starts_with("🗳️ Digest votes, last 7 days\n\n📡 Tue 01 Dec 08:00 · 👍 0 · 👎 1\n")
    );
    assert!(!week[0].contains("Sat 21 Nov"));
    let fortnight = bench
        .ask(ADMIN, "!radar votes 14", event_id!("$fortnight"))
        .await;
    assert!(
        fortnight[0].contains(
            "📡 Sat 21 Nov 08:00 (2/2) · 👍 1 · 👎 1\n🔴 ⭐ 5/5 · 👥 2 · Konzert im Hinterhof"
        ),
        "{fortnight:?}"
    );
    assert!(fortnight[0].find("Tue 01 Dec") < fortnight[0].find("Sat 21 Nov"));
    let month = bench
        .ask(ADMIN, "!radar votes 99", event_id!("$month"))
        .await;
    assert!(month[0].starts_with("🗳️ Digest votes, last 30 days"));
    assert!(!month[0].contains("Oct"), "kept a month: {month:?}");
}

impl crate::votes::DigestMessage {
    /// With a copy in the house room as `event`.
    fn with(mut self, event: &str) -> Self {
        self.copies = vec![crate::votes::Copy {
            room: room(HOUSE).to_owned(),
            event: event.try_into().unwrap(),
        }];
        self
    }

    fn sent(
        &self,
    ) -> Vec<(
        mxbot_common::matrix_sdk::ruma::OwnedRoomId,
        mxbot_common::matrix_sdk::ruma::OwnedEventId,
    )> {
        self.copies
            .iter()
            .map(|c| (c.room.clone(), c.event.clone()))
            .collect()
    }
}
