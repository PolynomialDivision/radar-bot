//! Share links in the digest, against the mock homeserver and a mocked share gate: which
//! digests have them, and when they end.

use super::*;
use crate::digest::{digest_job, post_digest};
use crate::links::{Links, LinksConfig};
use mxbot_common::{
    matrix_sdk::ruma::{event_id, EventId, RoomId, TransactionId, UserId},
    schedule::Outcome,
    testing::{
        closed_state, events, matrix_error, security,
        wiremock::{matchers::path_regex, Mock},
        Away, Homeserver, ShareGate,
    },
};
use serde_json::{json, Value};

const HOUSE: &str = "!house:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";

const POST: &str = "https://bsky.app/profile/someone.example/post/3labcdefgh2k";
const SITE: &str = "sky.example.org";
const PAGE: &str = "/profile/someone.example/post/3labcdefgh2k";
const NEWS: &str = "https://example.com/news/1";

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in two rooms, its digests with share links in the rooms named.
struct Bench {
    server: Homeserver,
    gate: ShareGate,
    bot: Bot,
    links: Links,
    shares: Shares,
    inbound: mxbot_common::dispatch::Inbound,
    /// Has the shares; each digest has items of its own.
    db: Db,
    store: PathBuf,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

async fn bench(named: &[&str]) -> Bench {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("radar-shares-{}", TransactionId::new()));
    let bot = server
        .start_bot(&store, &security("allowed_rooms = \"all\""))
        .await
        .unwrap();
    server.join(&bot, room(HOUSE)).await;
    server.join(&bot, room(ELSEWHERE)).await;
    server.accept_sends().await;
    let gate = ShareGate::start().await;
    let named: Vec<&RoomId> = named.iter().map(|id| room(id)).collect();
    let config: LinksConfig = toml::from_str(&format!(
        "[services.bluesky]\nfrontend = \"skylib\"\nurl = \"https://{SITE}\"\n[share]\n{}",
        gate.config(&named)
    ))
    .unwrap();
    let links = config.checked().unwrap();
    let db = Db::open(&store.join("items.db")).unwrap();
    let shares = db.shares(links.share.clone());
    let votes = votes::Votes::open(&store, false).await.unwrap();
    let inbound = inbound(
        &bot,
        db.clone(),
        Arc::new(Vec::new()),
        store.clone(),
        votes,
        shares.clone(),
    )
    .start()
    .await
    .unwrap();
    Bench {
        server,
        gate,
        bot,
        links,
        shares,
        inbound,
        db,
        store,
    }
}

impl Bench {
    /// Both rooms named and closed.
    async fn closed() -> Self {
        let bench = bench(&[HOUSE, ELSEWHERE]).await;
        for id in [HOUSE, ELSEWHERE] {
            bench.server.room_state(room(id), &closed_state()).await;
        }
        bench
    }

    /// The digest of 1 December with a Bluesky post and a news item. Called again, it is the
    /// same digest tried again: the same slot, the same items.
    async fn digest(&self) {
        let (items, _dir) = crate::testing::test_db();
        for (guid, title, link) in [
            ("a", "Brand in der Yourstreet", POST),
            ("b", "Spielstraße geplant", NEWS),
        ] {
            items
                .insert_queued(&FeedItem {
                    guid: guid.to_owned(),
                    source_name: "Local".to_owned(),
                    title: title.to_owned(),
                    link: Some(link.to_owned()),
                    score: 4,
                    max_score: 5,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let zone = mxbot_common::clock::Zone::DEFAULT;
        let slot = digest_job(zone, &["08:00".to_owned()])
            .unwrap()
            .latest("2026-12-01T09:00:00Z".parse().unwrap())
            .unwrap();
        let votes = votes::Votes::open(&self.store, false).await.unwrap();
        let outcome = post_digest(
            &self.bot,
            &items,
            &votes,
            &self.links,
            &self.shares,
            zone,
            &slot,
            3,
            2,
            24,
        )
        .await;
        assert_eq!(outcome, Outcome::Done);
    }

    /// Each digest message sent: its room, and what its two entries link to in the plain text;
    /// the HTML links to the same.
    async fn shown(&self) -> Vec<(String, Vec<String>)> {
        let mut shown = Vec::new();
        for message in self.server.sent().await {
            let links: Vec<String> = message
                .body()
                .lines()
                .filter_map(|line| line.strip_prefix("🔗 "))
                .map(str::to_owned)
                .collect();
            let html = message.content["formatted_body"].as_str().unwrap();
            for link in &links {
                assert!(
                    html.contains(&format!("🔗 <a href=\"{link}\">Open</a>")),
                    "{html}"
                );
            }
            shown.push((message.room.to_string(), links));
        }
        shown.sort();
        shown
    }

    /// Someone deletes `event` in `room_id`.
    async fn delete(&self, room_id: &str, event: &str, id: &EventId) {
        let redaction = events(room(room_id), &UserId::parse("@alice:example.org").unwrap())
            .redaction(<&EventId>::try_from(event).unwrap())
            .event_id(id)
            .into_raw_sync();
        self.server
            .deliver(&self.bot.client, &self.inbound, room(room_id), [redaction])
            .await;
    }

    /// The bot's message in `room_id`: the event the homeserver made of it.
    fn event_in(&self, room_id: &str) -> String {
        self.db
            .share_events()
            .into_iter()
            .find(|(room, _)| room == room_id)
            .expect("a message in the room")
            .1
    }
}

fn in_both(address: &str) -> Vec<(String, Vec<String>)> {
    [ELSEWHERE, HOUSE]
        .map(|room| (room.to_owned(), vec![address.to_owned(), NEWS.to_owned()]))
        .to_vec()
}

fn plain() -> String {
    format!("https://{SITE}{PAGE}")
}

fn shared(number: usize) -> String {
    format!("{}{PAGE}", ShareGate::base(number, SITE))
}

#[tokio::test]
async fn a_digest_for_named_closed_rooms_has_share_links() {
    let bench = Bench::closed().await;
    bench.digest().await;
    // one share for the message, whatever number of rooms; other links stay
    assert_eq!(bench.shown().await, in_both(&shared(1)));
    assert_eq!(bench.gate.made(), [SITE]);
    assert_eq!(bench.db.share_events().len(), 2);
}

#[tokio::test]
async fn one_room_that_may_not_have_them_means_none_for_all() {
    // named is only one of the two
    let bench_named = bench(&[HOUSE]).await;
    for id in [HOUSE, ELSEWHERE] {
        bench_named
            .server
            .room_state(room(id), &closed_state())
            .await;
    }
    let mut benches = vec![bench_named];
    // one of the two is open
    for (at, content) in [
        (0, json!({"join_rule": "public"})),
        (1, Value::Null),
        (2, json!({"history_visibility": "world_readable"})),
    ] {
        let bench = bench(&[HOUSE, ELSEWHERE]).await;
        let mut open = closed_state();
        open[at]["content"] = content;
        bench.server.room_state(room(HOUSE), &closed_state()).await;
        bench.server.room_state(room(ELSEWHERE), &open).await;
        benches.push(bench);
    }
    for bench in benches {
        bench.digest().await;
        assert_eq!(bench.shown().await, in_both(&plain()));
        assert!(bench.gate.made().is_empty() && bench.db.share_events().is_empty());
    }
}

#[tokio::test]
async fn without_a_share_the_digest_goes_out_with_the_plain_address() {
    for status in [404, 429, 503] {
        let bench = Bench::closed().await;
        bench.gate.fails(Some(status));
        bench.digest().await;
        assert_eq!(bench.shown().await, in_both(&plain()), "{status}");
        assert!(bench.db.share_events().is_empty());
    }
}

#[tokio::test]
async fn a_deleted_copy_ends_the_shares_of_the_digest() {
    let bench = Bench::closed().await;
    bench.digest().await;
    let (here, there) = (bench.event_in(HOUSE), bench.event_in(ELSEWHERE));
    // another message, and the other room's copy named here
    bench
        .delete(HOUSE, "$something-else", event_id!("$r1"))
        .await;
    bench.delete(HOUSE, &there, event_id!("$r2")).await;
    assert!(bench.gate.ended().is_empty());
    bench.delete(ELSEWHERE, &there, event_id!("$r3")).await;
    assert_eq!(bench.gate.ended(), [1]);
    // the other copy too: nothing is left to end
    bench.delete(HOUSE, &here, event_id!("$r4")).await;
    assert_eq!(bench.gate.ended(), [1]);
    assert!(bench.db.share_events().is_empty());
}

#[tokio::test]
async fn a_digest_tried_again_keeps_the_shares_of_both_tries() {
    let bench = Bench::closed().await;
    // the first try reaches one room only
    let refused = Away::default();
    Mock::given(refused.clone())
        .and(path_regex("elsewhere.*/send/"))
        .respond_with(matrix_error(403, "M_FORBIDDEN"))
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    refused.set(true);
    bench.digest().await;
    refused.set(false);
    let first = bench.event_in(HOUSE);
    bench.digest().await;
    // the homeserver keeps the first try in the room that has it: its share is not ended
    assert_eq!(bench.event_in(HOUSE), first);
    assert_eq!(bench.gate.made().len(), 2);
    assert!(bench.gate.ended().is_empty());
    let shown = bench.shown().await;
    assert!(
        shown.contains(&(HOUSE.to_owned(), vec![shared(1), NEWS.to_owned()]))
            && shown.contains(&(ELSEWHERE.to_owned(), vec![shared(2), NEWS.to_owned()])),
        "{shown:?}"
    );
    bench.delete(HOUSE, &first, event_id!("$r")).await;
    let mut ended = bench.gate.ended();
    ended.sort();
    assert_eq!(ended, [1, 2]);
}
