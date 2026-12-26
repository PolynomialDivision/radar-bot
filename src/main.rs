mod alerts;
mod classify;
mod compare;
mod config;
mod digest;
mod dry_run;
#[cfg(test)]
mod eval;
mod extract;
mod feed;
mod fetch;
mod filter;
mod geo;
#[cfg(test)]
mod hostile_input;
#[cfg(test)]
mod inbound_tests;
mod links;
mod model;
mod pipeline;
mod policy;
mod polling;
mod profile;
#[cfg(test)]
mod share_tests;
mod sources;
mod store;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod vote_tests;
mod votes;
mod weather;

use crate::config::derive_warning_region_keywords;
use crate::config::Config;
use crate::config::EmergencyConfig;
use crate::config::FilterConfig;
use crate::config::ScheduleConfig;
use crate::config::SourceConfig;
use crate::config::WeatherConfig;
use crate::digest::digest_job;
use crate::digest::digest_loop;
use crate::polling::poll_loop;
use crate::polling::source_verdict;
use crate::polling::PollCtx;
use crate::polling::{names_in, source_reports, PollLinks, SourceState};
use fetch::Http;
// Reached as `crate::…` by the warning and source modules.
use feed::{parse_feed, parse_feed_date, parse_feed_entries, FeedItem};
use geo::url_encode;
use std::path::PathBuf;
use std::sync::Arc;
use store::Db;

use anyhow::Result;
use mxbot_common::command::{Commands, Spec};
use mxbot_common::{
    clock::Zone,
    dispatch::{self, Call, Command, Event, InboundBuilder, Redaction},
    format::Message,
    matrix_sdk::Room,
    schedule::{self, Delivered},
    send::{self, SendKey},
    share::Shares,
    supervise::{self, supervise, supervise_ticking, Alive},
    Bot,
};

use tokio::time::Duration;
use tracing::{error, info, warn};

// ── Posting ───────────────────────────────────────────────────────────────────

/// Returns true if all rooms received the message. On false the caller should
/// requeue the items so they appear in the next digest.
pub(crate) async fn post_to_rooms(bot: &Bot, plain: &str, html: &str) -> bool {
    let failed = bot
        .broadcast_message(&Message::html(plain, html), &SendKey::fresh())
        .await;
    for (room, e) in &failed {
        error!("Failed to post to {room}: {e}");
    }
    failed.is_empty()
}

/// How long a scheduled post (digest, forecast) keeps retrying a homeserver
/// that does not answer (a restart, an outage of minutes).
pub(crate) const SEND_FOR: Duration = Duration::from_secs(10 * 60);
/// When a scheduled post that did not get through (or whose forecast could
/// not be fetched) is tried again, within its catch-up window.
pub(crate) const RETRY_AFTER: Duration = Duration::from_secs(15 * 60);
/// How late a digest or forecast missed by a restart still goes out.
pub(crate) const CATCH_UP: Duration = Duration::from_secs(3 * 60 * 60);

/// A scheduled post into `rooms`: transaction IDs from `key`
/// (it names the slot, so a post tried again gets no second copy where it
/// arrived), transient failures retried until `deadline`. Failures are
/// logged as [`post_to_rooms`] logs them.
pub(crate) async fn post_slot(
    rooms: impl IntoIterator<Item = Room>,
    plain: &str,
    html: &str,
    key: &str,
    deadline: std::time::Instant,
) -> Delivered {
    let message = Message::html(plain, html);
    let delivered = schedule::post_message(rooms, &message, key, deadline).await;
    for (room, e) in &delivered.failed {
        error!("Failed to post to {room}: {e}");
    }
    delivered
}

// ── main ──────────────────────────────────────────────────────────────────────

/// The bot's chat commands (`!admin …` is mxbot-common's).
const COMMANDS: Commands = Commands::flat(&[
    Spec::new("source-stats", "📊", "items per source")
        .usage("[hours]")
        .admin(),
    Spec::new("radar", "🔍", "shadow comparison, corpus candidates")
        .usage("vergleich [days] | korpus <words>")
        .admin(),
]);

/// [`COMMANDS`] with the digest votes (`[digest] votes`).
const COMMANDS_WITH_VOTES: Commands = Commands::flat(&[
    Spec::new("source-stats", "📊", "items per source")
        .usage("[hours]")
        .admin(),
    Spec::new(
        "radar",
        "🔍",
        "shadow comparison, corpus candidates, digest votes",
    )
    .usage("vergleich [days] | korpus <words> | votes [days]")
    .admin(),
]);

/// Admin-only `!radar vergleich [days]`, `!radar korpus <words>` and, with the digest votes,
/// `!radar votes [days]`.
async fn radar_reply(
    db: &Db,
    args: &str,
    store_dir: &std::path::Path,
    bot: &Bot,
    votes: &votes::Votes,
) -> String {
    let (sub, rest) = args.trim().split_once(' ').unwrap_or((args.trim(), ""));
    match sub {
        "votes" if votes.is_on() => {
            votes
                .overview(&bot.client, rest, chrono::Utc::now().timestamp())
                .await
        }
        "vergleich" => {
            let days = compare::days_of(rest);
            let since = chrono::Utc::now().timestamp() - i64::from(days) * 86_400;
            match db.compare_since(since).await {
                Ok(rows) => compare::comparison_report(&rows, days),
                Err(e) => {
                    warn!("!radar vergleich failed: {e:#}");
                    "❌ Vergleich fehlgeschlagen.".to_owned()
                }
            }
        }
        "korpus" if !rest.trim().is_empty() => {
            let words: Vec<String> = rest.split_whitespace().map(str::to_owned).collect();
            match corpus_candidate(db, words, store_dir).await {
                Ok(Some(title)) => format!("📝 Vorgemerkt: {title}"),
                Ok(None) => "🤷 Keine Beobachtung mit diesen Wörtern im Titel.".to_owned(),
                Err(e) => {
                    warn!("!radar korpus failed: {e:#}");
                    "❌ Vormerken fehlgeschlagen.".to_owned()
                }
            }
        }
        _ if votes.is_on() => {
            "🔍 !radar vergleich [Tage] · !radar korpus <Wörter> · !radar votes [days]".to_owned()
        }
        _ => "🔍 !radar vergleich [Tage] · !radar korpus <Wörter>".to_owned(),
    }
}

/// Appends the newest observation titled with `words` to `corpus-candidates.jsonl` in the
/// store directory, with an empty `class`, for the owner to anonymise and label. Never into
/// the repository.
async fn corpus_candidate(
    db: &Db,
    words: Vec<String>,
    store_dir: &std::path::Path,
) -> Result<Option<String>> {
    use std::io::Write;
    let Some(entry) = db.newest_observation_titled(words).await? else {
        return Ok(None);
    };
    let path = store_dir.join("corpus-candidates.jsonl");
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)?;
    writeln!(file, "{entry}")?;
    Ok(entry["title"].as_str().map(str::to_owned))
}

/// Admin-only `!source-stats [hours]`: the failing, stale and silent sources, then one line
/// per source with what it gave in the last `hours` (sources with nothing left out).
async fn source_stats_reply(db: &Db, args: &str, sources: &[SourceConfig]) -> String {
    let hours = args
        .split_whitespace()
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(24)
        .clamp(1, 24 * 30);
    let now = chrono::Utc::now().timestamp();
    let mut lines = vec![format!("📊 Source stats, last {hours}h")];
    let names: Vec<String> = sources.iter().map(|s| s.name.clone()).collect();
    match (
        db.source_health().await,
        source_reports(db, sources, now).await,
    ) {
        (Ok(health), Ok(reports)) => {
            let (failing, _) = source_verdict(&health, &names, now);
            for (label, group) in [
                (
                    format!("⚠️ Failing {} polls in a row", store::FAILING_AFTER),
                    failing,
                ),
                (
                    "🕸️ Stale, newest entry too old".to_owned(),
                    names_in(&reports, SourceState::Stale),
                ),
                (
                    "🔇 No new item for 30 days".to_owned(),
                    names_in(&reports, SourceState::Silent),
                ),
            ] {
                if !group.is_empty() {
                    lines.push(format!("{label}: {}", group.join(", ")));
                }
            }
        }
        (Err(e), _) | (_, Err(e)) => warn!("!source-stats: source states failed: {e:#}"),
    }
    match db.source_stats_summary(hours).await {
        Ok(stats) => {
            let active: Vec<String> = stats
                .iter()
                .filter(|s| s.total + s.queued + s.candidate + s.dropped + s.retry_later > 0)
                .map(|s| {
                    format!(
                        "📰 {}: 📥 {} · 📬 {} · 🔎 {} · 🗑️ {} · 🔁 {}",
                        s.source_name, s.total, s.queued, s.candidate, s.dropped, s.retry_later
                    )
                })
                .collect();
            if active.is_empty() {
                lines.push(format!("🤷 No source gave anything in the last {hours}h."));
            } else {
                lines.push(String::new());
                lines.extend(active);
            }
        }
        Err(e) => {
            warn!("!source-stats failed: {e}");
            lines.push("❌ Source stats query failed.".to_owned());
        }
    }
    lines.join("\n")
}

/// `text` to the admins, in their direct chats with the bot; without one it is only logged.
async fn tell_admins(bot: &Bot, text: &str) {
    let admins = bot.admins();
    if send::admin_rooms(&bot.client, &admins).is_empty() {
        warn!("No admin chat for: {text}");
        return;
    }
    // a chat it failed in is logged there
    let _ = send::tell_admins(
        &bot.client,
        &admins,
        &Message::plain(text),
        &SendKey::fresh(),
    )
    .await;
}

/// The weekly summary of sources that are not ok: Monday, at the first digest time.
fn source_summary_job(zone: Zone, schedule: &ScheduleConfig) -> schedule::Job {
    let at = schedule
        .digest_times
        .first()
        .and_then(|t| t.parse::<mxbot_common::config::TimeOfDay>().ok())
        .unwrap_or(mxbot_common::config::TimeOfDay::new(8, 0));
    let rule = schedule::Rule::Weekly {
        day: chrono::Weekday::Mon,
        at,
    };
    schedule::Job::new(
        "source-summary",
        zone,
        schedule::Delivery::AtLeastOnce,
        CATCH_UP,
        move || Some(rule.clone()),
    )
}

/// The command line: `radar-bot [--dry-run [--fixtures DIR] [--db FILE]] [CONFIG.toml]`, or
/// `radar-bot --check-config CONFIG.toml`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Args {
    pub(crate) config: PathBuf,
    pub(crate) check_config: bool,
    pub(crate) dry_run: bool,
    pub(crate) fixtures: Option<PathBuf>,
    pub(crate) db: Option<PathBuf>,
}

impl Args {
    pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut parsed = Args {
            config: PathBuf::from("config.toml"),
            check_config: false,
            dry_run: false,
            fixtures: None,
            db: None,
        };
        let mut config = None;
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--dry-run" => parsed.dry_run = true,
                "--check-config" => parsed.check_config = true,
                "--fixtures" | "--db" => {
                    let value = args
                        .next()
                        .ok_or_else(|| anyhow::anyhow!("{arg} needs a path"))?;
                    if arg == "--fixtures" {
                        parsed.fixtures = Some(value.into());
                    } else {
                        parsed.db = Some(value.into());
                    }
                }
                _ if !arg.starts_with('-') && config.is_none() => {
                    config = Some(PathBuf::from(arg));
                }
                _ => anyhow::bail!(
                    "unknown argument {arg:?}; usage: radar-bot [--dry-run [--fixtures DIR] [--db FILE]] [CONFIG.toml] | --check-config CONFIG.toml"
                ),
            }
        }
        if !parsed.dry_run && (parsed.fixtures.is_some() || parsed.db.is_some()) {
            anyhow::bail!("--fixtures and --db only go with --dry-run");
        }
        if parsed.check_config && (parsed.dry_run || config.is_none()) {
            anyhow::bail!("--check-config takes a configuration file and nothing else");
        }
        if let Some(config) = config {
            parsed.config = config;
        }
        Ok(parsed)
    }
}

/// The HTTP client under [`Http`]: no redirects of its own ([`Http`] follows them, one hop at
/// a time), the User-Agent set per request.
pub(crate) fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(60))
        .build()?)
}

/// `--check-config`: the configuration loads and validates; one line per source. No network,
/// no store.
fn check_config(path: &std::path::Path) -> Result<()> {
    let config: Config = mxbot_common::config::load_toml(path)?;
    config.validate()?;
    for source in &config.sources {
        println!("{}", source_line(source));
    }
    println!(
        "{}: {} source(s), valid",
        path.display(),
        config.sources.len()
    );
    Ok(())
}

/// A source for `--check-config`: its type, id and name.
fn source_line(source: &SourceConfig) -> String {
    let kind = match source.source_type {
        sources::SourceType::Rss => "rss",
        sources::SourceType::GoogleNews => "google_news",
        sources::SourceType::Bluesky => "bluesky",
    };
    format!("{kind:<12} {:<32} {}", source.id(), source.name)
}

/// The reference point of `profile` (none: distance scoring off), with its district (Bezirk)
/// in `filter.home_borough`.
pub(crate) fn apply_profile(
    profile: Option<&profile::HomeProfile>,
    filter: &mut FilterConfig,
) -> Option<(f64, f64)> {
    filter.home_borough = profile.and_then(|p| p.borough.clone());
    if profile.is_some() && filter.home_borough.is_none() {
        warn!("The reference district is unknown, district hints ignored");
    }
    profile.map(profile::HomeProfile::point)
}

/// The Bluesky credentials and shared session, when configured.
pub(crate) fn bluesky_context(config: &Config) -> Option<sources::BlueskyContext> {
    match (&config.bluesky.identifier, &config.bluesky.password) {
        (Some(identifier), Some(password)) => {
            info!("Bluesky credentials configured for {identifier}");
            Some(sources::BlueskyContext {
                identifier: identifier.clone(),
                password: password.clone(),
                session: sources::bluesky::new_shared_session(),
            })
        }
        _ => {
            let has_bluesky = config
                .sources
                .iter()
                .any(|s| matches!(s.source_type, sources::SourceType::Bluesky));
            if has_bluesky {
                warn!("Bluesky source(s) configured but [bluesky] identifier/password missing, searches will fail");
            }
            None
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    let args = Args::parse(std::env::args().skip(1))?;
    if args.check_config {
        if let Err(e) = check_config(&args.config) {
            eprintln!("{}: {e:#}", args.config.display());
            // EX_CONFIG, so that a deployment tells a refused config from any other failure
            std::process::exit(78);
        }
        return Ok(());
    }
    if args.dry_run {
        dry_run::init_logging();
        let config: Config = mxbot_common::config::load_toml(&args.config)?;
        config.validate()?;
        return dry_run::run(config, args.fixtures.as_deref(), args.db.as_deref()).await;
    }

    mxbot_common::logging::init("radar_bot");
    let config: Config = mxbot_common::config::load_toml(&args.config)?;
    config.validate()?;
    let links = config.links.checked()?;
    let source_configs: Arc<Vec<SourceConfig>> = Arc::new(config.sources.clone());
    // `TZ` (as compose sets it), else Europe/Berlin: the digest and forecast times.
    let zone = Zone::resolve(None)?;

    // radar-bot keeps its Matrix sqlite store in store/matrix_store/, next to
    // store/items.db.
    let store_dir = mxbot_common::config::store_path_from_env();
    let bot = Bot::builder("radar-bot", env!("CARGO_PKG_VERSION"))
        .store_path(&store_dir)
        .matrix_store_path(store_dir.join("matrix_store"))
        .admin_help("📊 !source-stats [hours]: items per source")
        .start(&config.matrix, &config.security)
        .await?;

    let db = Db::open(&store_dir.join("items.db"))?;
    let votes = votes::Votes::open(&store_dir, config.digest.votes).await?;
    let shares = db.shares(links.share.clone());
    shares.keep_sweeping();
    supervise_ticking(
        "radar retention",
        Duration::from_secs(2 * 86_400),
        |alive| retention_loop(db.clone(), alive),
    );

    inbound(
        &bot,
        db.clone(),
        source_configs.clone(),
        store_dir.clone(),
        votes.clone(),
        shares.clone(),
    )
    .start()
    .await?;

    info!("Performing initial sync...");
    bot.initial_sync().await;
    info!(
        "Initial sync complete. {} source(s) configured.",
        config.sources.len()
    );

    // Crash recovery: anything left in 'processing' from last run goes back to 'queued'.
    let recovered = db.recover_processing().await?;
    if recovered > 0 {
        warn!(
            "{recovered} item(s) recovered from interrupted digest, will retry at next digest time"
        );
    }

    let http = Http::live(http_client()?, config.http.agents());
    let bluesky = bluesky_context(&config);
    let dwd_region_keywords = if config.weather.alerts_enabled {
        derive_warning_region_keywords(&config.filter, &config.weather)
    } else {
        Vec::new()
    };
    if config.weather.alerts_enabled && dwd_region_keywords.is_empty() {
        warn!("DWD weather warnings disabled, no weather.warning_region_keywords, geocode_city, or reference_address city found");
    } else if !dwd_region_keywords.is_empty() {
        info!(
            "DWD weather warning region keyword(s): {:?}",
            dwd_region_keywords
        );
    }

    if let Some(job) = digest_job(zone, &config.schedule.digest_times) {
        // A digest's run: the DB, then its chunks retried for SEND_FOR at most.
        let within = job.stall_after(SEND_FOR + Duration::from_secs(10 * 60));
        supervise_ticking("radar digest", within, |alive| {
            digest_loop(
                bot.clone(),
                job,
                db.clone(),
                votes.clone(),
                links,
                shares,
                config.filter.digest_threshold,
                config.filter.candidate_min_sources,
                config.filter.candidate_retention_hours,
                alive,
            )
        });
    }

    let home = profile::HomeConfig::of(&config.filter);
    let loops = Loops {
        bot: bot.clone(),
        http: http.clone(),
        db: db.clone(),
        zone,
        sources: config.sources,
        filter: config.filter,
        schedule: config.schedule,
        weather: config.weather,
        emergency: config.emergency,
        dwd_region_keywords,
        bluesky,
    };
    match home {
        Some(home) => {
            let (publish, profile) = tokio::sync::watch::channel(None);
            supervise("radar profile", async move {
                let alive = supervise::report("radar profile");
                profile::keep_profile(db, http, home, alive, profile::RETRY, publish).await
            });
            loops.start(Some(profile));
        }
        None => {
            warn!("No reference_address or lat/lon configured: distance scoring, weather and NINA disabled");
            loops.start(None);
        }
    }

    // Continuous Matrix sync
    bot.run().await
}

/// Once a day, the first at the start: delete what has outlived its use
/// ([`Db::apply_retention`]). A failure waits for the next day, as a success does.
async fn retention_loop(db: Db, alive: Alive) {
    const DAY: Duration = Duration::from_secs(86_400);
    let report = alive.clone();
    schedule::Every::new("radar retention", DAY)
        .run(Some(alive), move || {
            let (db, alive) = (db.clone(), report.clone());
            async move {
                match db.apply_retention(chrono::Utc::now().timestamp()).await {
                    Ok(n) => {
                        if n > 0 {
                            info!("Retention: deleted {n} old row(s)");
                        }
                        alive.ok();
                    }
                    Err(e) => {
                        warn!("Retention failed: {e:#}");
                        alive.failed(format!("{e:#}"));
                    }
                }
                schedule::Outcome::Done
            }
        })
        .await
}

/// The loops that need the reference point (poll, weather, warnings) and what they run with.
struct Loops {
    bot: Bot,
    http: Http,
    db: Db,
    zone: Zone,
    sources: Vec<SourceConfig>,
    filter: FilterConfig,
    schedule: ScheduleConfig,
    weather: WeatherConfig,
    emergency: EmergencyConfig,
    dwd_region_keywords: Vec<String>,
    bluesky: Option<sources::BlueskyContext>,
}

impl Loops {
    /// The warnings start at once (with the home profile once `home` has it); the loops that
    /// measure from the point (forecast, poll) start once it is known, or at once without a
    /// configured home.
    fn start(self, home: Option<HomeUpdates>) {
        let Loops {
            bot,
            http,
            db,
            zone,
            sources,
            filter,
            schedule,
            weather,
            emergency,
            dwd_region_keywords,
            bluesky,
        } = self;

        if emergency.enabled {
            // Without a configured home: a channel that stays empty.
            let profile = home
                .clone()
                .unwrap_or_else(|| tokio::sync::watch::channel(None).1);
            // A round takes well under two minutes (every request has a timeout).
            let within = Duration::from_secs(3 * (emergency.poll_interval_secs + 120));
            let config = alerts::AlertConfig {
                home: profile,
                dwd_region_keywords,
                dwd_lead: Duration::from_secs(weather.warning_lead_hours * 3600),
                max_distance_km: emergency.max_distance_km,
                poll_interval_secs: emergency.poll_interval_secs,
                quakes: emergency.quakes,
                zone,
            };
            let rooms = alerts::Rooms::new(bot.clone());
            supervise_ticking("radar alerts", within, |alive| {
                alerts::alert_loop(rooms.clone(), http.clone(), db.clone(), config, alive)
            });
        }

        let measured = Measured {
            bot,
            http,
            db,
            zone,
            sources,
            filter,
            schedule,
            weather,
            bluesky,
        };
        match home {
            None => measured.start(None, None),
            Some(mut updates) => {
                tokio::spawn(async move {
                    let first = match updates.wait_for(Option::is_some).await {
                        Ok(profile) => profile.clone(),
                        Err(_) => {
                            error!("The home profile task ended before a profile was known");
                            return;
                        }
                    };
                    measured.start(first, Some(updates));
                });
            }
        }
    }
}

/// The home profile as the profile task publishes it.
type HomeUpdates = tokio::sync::watch::Receiver<Option<profile::HomeProfile>>;

/// The loops that measure from the reference point and what they run with.
struct Measured {
    bot: Bot,
    http: Http,
    db: Db,
    zone: Zone,
    sources: Vec<SourceConfig>,
    filter: FilterConfig,
    schedule: ScheduleConfig,
    weather: WeatherConfig,
    bluesky: Option<sources::BlueskyContext>,
}

impl Measured {
    fn start(self, profile: Option<profile::HomeProfile>, updates: Option<HomeUpdates>) {
        let Measured {
            bot,
            http,
            db,
            zone,
            sources,
            mut filter,
            schedule,
            weather,
            bluesky,
        } = self;
        let ref_point = apply_profile(profile.as_ref(), &mut filter);

        if weather.enabled {
            if let Some(pt) = ref_point {
                // Validated at start.
                let post_time = weather
                    .forecast_time(&schedule)
                    .expect("a valid forecast time");
                let job = weather::weather_job(zone, post_time);
                // A forecast's run: its fetch (15 s), then the post retried for SEND_FOR.
                let within = job.stall_after(SEND_FOR + Duration::from_secs(5 * 60));
                let provider = weather.provider.clone();
                supervise_ticking("radar weather", within, |alive| {
                    weather::weather_loop(
                        bot.clone(),
                        http.clone(),
                        db.clone(),
                        pt,
                        job,
                        provider,
                        alive,
                    )
                });
            } else {
                warn!("Weather forecast disabled, no reference point");
            }
        }

        // A round with a cold geocode cache can take several minutes (Nominatim allows one
        // request per second), so allow ten per round.
        let minutes = schedule.poll_interval_minutes;
        let within_poll = Duration::from_secs(3 * (minutes + 10) * 60);
        let ctx = PollCtx::new(http.clone(), filter, ref_point, zone);
        let (admins, mut notices) = tokio::sync::mpsc::unbounded_channel::<String>();
        {
            let bot = bot.clone();
            tokio::spawn(async move {
                while let Some(notice) = notices.recv().await {
                    tell_admins(&bot, &notice).await;
                }
            });
        }
        let job = source_summary_job(zone, &schedule);
        let within = job.stall_after(SEND_FOR);
        {
            let (bot, db, sources) = (bot.clone(), db.clone(), sources.clone());
            supervise_ticking("radar source summary", within, |alive| {
                schedule::run(job, db.clone(), alive, move |_slot| {
                    let (bot, db, sources) = (bot.clone(), db.clone(), sources.clone());
                    async move {
                        let now = chrono::Utc::now().timestamp();
                        match polling::weekly_source_summary(&db, &sources, now).await {
                            Ok(Some(summary)) => {
                                tell_admins(&bot, &summary).await;
                                schedule::Outcome::Done
                            }
                            Ok(None) => schedule::Outcome::Skipped,
                            Err(e) => {
                                warn!("Weekly source summary failed: {e:#}");
                                schedule::Outcome::RetryIn(RETRY_AFTER)
                            }
                        }
                    }
                })
            });
        }
        let links = PollLinks {
            home: updates,
            admins: Some(admins),
        };
        supervise_ticking("radar poll", within_poll, |alive| {
            poll_loop(ctx, db.clone(), sources, minutes, bluesky, links, alive)
        });
    }
}

/// What the bot receives (the admin console runs in the pipeline): `!source-stats` and
/// `!radar` from admins, in any room the bot is in, and deletions: the share links of a digest
/// message end when one of its copies is deleted.
fn inbound(
    bot: &Bot,
    db: Db,
    source_configs: Arc<Vec<SourceConfig>>,
    store_dir: std::path::PathBuf,
    votes: votes::Votes,
    shares: Shares,
) -> InboundBuilder {
    let commands = if votes.is_on() {
        COMMANDS_WITH_VOTES
    } else {
        COMMANDS
    };
    let own = bot.clone();
    bot.inbound()
        .commands(commands)
        .on_redaction(move |event: Event, redaction: Redaction| {
            let shares = shares.clone();
            async move {
                let Some(deleted) = redaction.target else {
                    return dispatch::Outcome::Done;
                };
                match shares.deleted(event.room.room_id(), &deleted).await {
                    Ok(()) => dispatch::Outcome::Done,
                    Err(e) => {
                        warn!("Share links of a deleted message not ended (tried again): {e:#}");
                        dispatch::Outcome::RetryIn(Duration::from_secs(60))
                    }
                }
            }
        })
        .on_command(move |event: Event, command: Command| {
            let (db, source_configs, store_dir, bot, votes) = (
                db.clone(),
                source_configs.clone(),
                store_dir.clone(),
                own.clone(),
                votes.clone(),
            );
            async move {
                let reply = match &command.call {
                    Call::Run { .. } if command.is("source-stats") => {
                        source_stats_reply(&db, command.rest(), &source_configs).await
                    }
                    Call::Run { .. } if command.is("radar") => {
                        radar_reply(&db, command.rest(), &store_dir, &bot, &votes).await
                    }
                    Call::Refused(_) => {
                        warn!("Admin command from non-admin {}, ignored", event.sender);
                        return;
                    }
                    _ => return,
                };
                send::post(&event.room, &Message::plain(reply), &SendKey::fresh())
                    .await
                    .ok();
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mxbot_common::command::Parsed;

    fn args(list: &[&str]) -> Result<Args> {
        Args::parse(list.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn the_command_line_takes_a_config_and_the_dry_run_flags_only() {
        assert_eq!(
            args(&["/app/config/config.toml"]).unwrap().config,
            PathBuf::from("/app/config/config.toml")
        );
        assert_eq!(args(&[]).unwrap().config, PathBuf::from("config.toml"));
        let dry = args(&[
            "--dry-run",
            "--fixtures",
            "tests/fixtures",
            "config.toml.example",
        ]);
        assert_eq!(dry.unwrap().config, PathBuf::from("config.toml.example"));
        let dry = args(&["--dry-run", "--fixtures", "fx", "--db", "copy.db", "c.toml"]).unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.fixtures, Some(PathBuf::from("fx")));
        assert_eq!(dry.db, Some(PathBuf::from("copy.db")));

        assert!(args(&["--test"]).is_err());
        assert!(args(&["a.toml", "b.toml"]).is_err());
        assert!(args(&["--fixtures", "fx"]).is_err());
        assert!(args(&["--dry-run", "--db"]).is_err());
    }

    #[test]
    fn source_stats_is_an_admin_command_with_hours() {
        let run = COMMANDS.parse_as("!source-stats 48", || true);
        let Parsed::Run(command) = run else {
            panic!("{run:?}");
        };
        assert!(command.is("source-stats"));
        assert_eq!(command.rest, "48");
        assert!(matches!(
            COMMANDS.parse_as("!source-stats", || false),
            Parsed::Refused(_)
        ));
        assert_eq!(COMMANDS.parse("!weather"), Parsed::NotOurs);
    }

    #[test]
    fn check_config_validates_without_network_or_store() {
        let example = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config.toml.example");
        assert!(args(&["--check-config", "c.toml"]).unwrap().check_config);
        assert!(args(&["--check-config"]).is_err());
        assert!(args(&["--check-config", "--dry-run", "c.toml"]).is_err());

        check_config(&example).unwrap();

        let typo = std::fs::read_to_string(&example)
            .unwrap()
            .replace("digest_threshold = 2", "digest_treshold = 2");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, typo).unwrap();
        let error = format!("{:#}", check_config(&path).unwrap_err());
        assert!(error.contains("digest_treshold"), "{error}");
    }

    #[test]
    fn check_config_lists_type_id_and_name() {
        let source: SourceConfig = toml::from_str(
            "name = \"Local Police\"\ntype = \"rss\"\nurl = \"https://example.com/rss\"",
        )
        .unwrap();
        let line = source_line(&source);
        assert!(line.starts_with("rss"), "{line}");
        assert!(line.contains("local-police"), "{line}");
        assert!(line.ends_with("Local Police"), "{line}");
    }

    /// The retention runs once at the start, reports it, expects a day between rounds, and does
    /// not run again before then.
    #[tokio::test]
    async fn the_retention_runs_at_the_start_and_then_once_a_day() {
        use mxbot_common::supervise::{report, snapshot};
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("items.db")).unwrap();
        let name = "radar retention under test";
        let task = tokio::spawn(retention_loop(db, report(name)));
        let status = || snapshot().into_iter().find(|t| t.name == name).unwrap();
        for _ in 0..100 {
            if status().ok_total > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        task.abort();
        let t = status();
        assert_eq!((t.ok_total, t.failed_total), (1, 0));
        assert_eq!(t.expected, Some(Duration::from_secs(86_400)));
        assert_eq!(t.next_due, None);
    }
}
