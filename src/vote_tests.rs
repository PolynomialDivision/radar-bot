//! The digest in the rooms, against the mock homeserver: what it posts.

use super::*;
use crate::digest::{digest_job, post_digest};
use mxbot_common::{
    matrix_sdk::ruma::{RoomId, TransactionId, UserId},
    schedule::{Outcome, Slot},
    testing::{security, Homeserver},
};

const HOUSE: &str = "!house:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in two rooms and an admin's direct chat, with an item store, as `main` starts it.
struct Bench {
    server: Homeserver,
    bot: Bot,
    db: Db,
    store: PathBuf,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

async fn bench() -> Bench {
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
    let db = Db::open(&store.join("items.db")).unwrap();
    Bench {
        server,
        bot,
        db,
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

impl Bench {
    /// The digest of `slot`, as the digest job runs it (threshold 3).
    async fn digest(&self, slot: &Slot) -> Outcome {
        post_digest(
            &self.bot,
            &self.db,
            mxbot_common::clock::Zone::DEFAULT,
            slot,
            3,
            2,
            24,
        )
        .await
    }
}

/// Today: a digest is one message per broadcast room (not the admin's direct chat), `m.text`
/// with HTML, no relation, nothing under it; its items are posted.
#[tokio::test]
async fn a_digest_is_one_message_in_each_room_with_nothing_under_it() {
    let bench = bench().await;
    queue(&bench.db, "a", "Brand in der Yourstreet", 4).await;
    queue(&bench.db, "b", "Spielstraße in der Yourstreet geplant", 3).await;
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
        assert!(message.body().contains("Brand in der Yourstreet"));
        assert!(message
            .body()
            .contains("Spielstraße in der Yourstreet geplant"));
        assert!(!message.body().contains("Too far away"));
        assert_eq!(message.content["format"], "org.matrix.custom.html");
        assert_eq!(message.rel_type(), None);
        assert_eq!(message.content["m.mentions"], serde_json::json!({}));
    }
    assert!(bench.db.take_for_digest(3).await.unwrap().is_empty());
    assert_eq!(bench.db.list_recent_posted(3_600).await.unwrap().len(), 2);
    // nothing new: no digest, nothing sent
    assert_eq!(bench.digest(&slot("2026-12-02")).await, Outcome::Skipped);
    assert_eq!(bench.server.sent().await.len(), 2);
}
