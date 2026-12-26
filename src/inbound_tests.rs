//! What reaches the bot and what it answers, against the mock homeserver.

use super::*;
use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, MilliSecondsSinceUnixEpoch, RoomId,
        TransactionId, UserId,
    },
    testing::{deliver, events, security, Homeserver},
};

const HOUSE: &str = "!house:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";

struct Radar {
    server: Homeserver,
    bot: Bot,
    inbound: mxbot_common::dispatch::Inbound,
    store: PathBuf,
}

impl Drop for Radar {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in a house room, another room and an admin's direct chat, with an empty item
/// database, receiving as `main` does.
async fn radar_bot() -> Radar {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("radar-inbound-{}", TransactionId::new()));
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
    // the digest votes switched off: `!radar` as before (vote_tests has them on)
    let votes = crate::votes::Votes::open(&store, false).await.unwrap();
    let shares = db.shares(None);
    let inbound = inbound(&bot, db, Arc::new(Vec::new()), store.clone(), votes, shares)
        .start()
        .await
        .unwrap();
    Radar {
        server,
        bot,
        inbound,
        store,
    }
}

impl Radar {
    /// `events` in `room`, one sync, handled.
    async fn deliver(&self, room_id: &str, events: Vec<Raw<AnySyncTimelineEvent>>) {
        deliver(
            self.server.server(),
            &self.bot.client,
            &self.inbound,
            room(room_id),
            events,
        )
        .await;
    }

    /// What the bot sent, as (room, first line), sorted.
    async fn sent(&self) -> Vec<(String, String)> {
        let mut sent: Vec<_> = self
            .server
            .sent()
            .await
            .into_iter()
            .map(|sent| (sent.room.to_string(), sent.first_line().to_owned()))
            .collect();
        sent.sort();
        sent
    }
}

fn from(
    room_id: &str,
    sender: &str,
) -> mxbot_common::testing::sdk_test::event_factory::EventFactory {
    events(room(room_id), &UserId::parse(sender).unwrap())
}

fn line(room: &str, first: &str) -> (String, String) {
    (room.to_owned(), first.to_owned())
}

const STATS: &str = "📊 Source stats, last 24h";

#[tokio::test]
async fn what_the_bot_answers_and_what_not() {
    let radar = radar_bot().await;
    let own = radar.bot.user_id.to_string();
    let admin = from(HOUSE, ADMIN);
    let two_days_ago = from(HOUSE, ADMIN)
        .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000);
    radar
        .deliver(
            HOUSE,
            vec![
                admin
                    .text_msg("!source-stats")
                    .event_id(event_id!("$stats"))
                    .into_raw_sync(),
                from(HOUSE, &own)
                    .text_msg("!source-stats")
                    .event_id(event_id!("$own"))
                    .into_raw_sync(),
                from(HOUSE, ALICE)
                    .text_msg("!source-stats")
                    .event_id(event_id!("$not-admin"))
                    .into_raw_sync(),
                admin
                    .text_msg("* !source-stats")
                    .edit(
                        event_id!("$stats"),
                        RoomMessageEventContentWithoutRelation::text_plain("!source-stats"),
                    )
                    .event_id(event_id!("$edit"))
                    .into_raw_sync(),
                admin
                    .text_msg("> <@bob:example.org> hi\n\n!source-stats")
                    .event_id(event_id!("$reply"))
                    .into_raw_sync(),
                admin
                    .notice("!source-stats")
                    .event_id(event_id!("$notice"))
                    .into_raw_sync(),
                admin
                    .text_msg("!Source-Stats 48")
                    .event_id(event_id!("$case"))
                    .into_raw_sync(),
                two_days_ago
                    .text_msg("!radar")
                    .event_id(event_id!("$old"))
                    .into_raw_sync(),
            ],
        )
        .await;
    // any room the bot is in, the admin's direct chat too; the console answers its own
    radar
        .deliver(
            ELSEWHERE,
            vec![from(ELSEWHERE, ADMIN)
                .text_msg("!source-stats 2")
                .event_id(event_id!("$elsewhere"))
                .into_raw_sync()],
        )
        .await;
    radar
        .deliver(
            ADMIN_DM,
            vec![
                from(ADMIN_DM, ADMIN)
                    .text_msg("!source-stats")
                    .event_id(event_id!("$dm"))
                    .into_raw_sync(),
                from(ADMIN_DM, "@carol:example.org")
                    .text_msg("!source-stats")
                    .event_id(event_id!("$dm-stranger"))
                    .into_raw_sync(),
            ],
        )
        .await;
    // the reply is answered: the table reads past a reply's quoted fallback
    assert_eq!(
        radar.sent().await,
        [
            line(ADMIN_DM, STATS),
            line(ELSEWHERE, "📊 Source stats, last 2h"),
            line(HOUSE, STATS),
            line(HOUSE, STATS),
            line(HOUSE, "📊 Source stats, last 48h"),
            line(HOUSE, RADAR_USAGE),
        ]
    );
}

const RADAR_USAGE: &str = "🔍 !radar vergleich [Tage] · !radar korpus <Wörter>";

#[tokio::test]
async fn a_command_the_server_sends_twice_is_answered_once() {
    let radar = radar_bot().await;
    let asked = || {
        from(HOUSE, ADMIN)
            .text_msg("!source-stats")
            .event_id(event_id!("$asked"))
            .into_raw_sync()
    };
    radar.deliver(HOUSE, vec![asked()]).await;
    radar.deliver(HOUSE, vec![asked()]).await;
    assert_eq!(radar.sent().await, [line(HOUSE, STATS)]);
}

/// A notice for the admins goes into the admin's direct chat only, as plain text; without such
/// a chat it goes nowhere (only into the log).
#[tokio::test]
async fn a_notice_for_the_admins_goes_into_their_direct_chats_only() {
    let radar = radar_bot().await;
    tell_admins(&radar.bot, "⚠️ Source down\nsecond line").await;
    let sent = radar.server.sent().await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].room.as_str(), ADMIN_DM);
    assert_eq!(sent[0].event_type, "m.room.message");
    assert_eq!(
        sent[0].content,
        serde_json::json!({"msgtype": "m.text", "body": "⚠️ Source down\nsecond line",
                           "m.mentions": {}})
    );

    // a bot with no admin's direct chat: nothing sent
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("radar-inbound-{}", TransactionId::new()));
    let bot = server
        .start_bot(
            &store,
            &security("admin_users = [\"@admin:example.org\"]\nallowed_rooms = \"all\""),
        )
        .await
        .unwrap();
    server.join(&bot, room(HOUSE)).await;
    server.accept_sends().await;
    tell_admins(&bot, "⚠️ Source down").await;
    assert!(server.sent().await.is_empty());
    let _ = std::fs::remove_dir_all(&store);
}
