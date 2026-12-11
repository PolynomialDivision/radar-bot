//! Official warnings, posted at once: NINA, DWD, and optionally USGS and GDACS.

mod dwd;
mod nina;
mod post;
mod quakes;
#[cfg(test)]
mod tests;

pub(crate) use nina::nina_ags_for_city;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use anyhow::{bail, Result};
use mxbot_common::{clock::Zone, supervise::Alive};
use tokio::time::sleep;
use tracing::warn;

use crate::fetch::{FetchError, Http, Response};
use crate::store::Db;
use dwd::check_dwd_weather_warnings;
use nina::check_nina;
pub(crate) use post::{AlertRooms, Rooms};
use quakes::{check_gdacs, check_usgs};

const DWD_ACTIVE_RECONCILE_INTERVAL: Duration = Duration::from_secs(60 * 60);

pub struct AlertConfig {
    /// The home profile, once known: its point for the DWD cell test, its region for NINA.
    /// Until then DWD runs without the cell test (it fails open) and NINA waits.
    pub home: tokio::sync::watch::Receiver<Option<crate::profile::HomeProfile>>,
    /// DWD warning region keywords, e.g. ["Berlin"]. Empty = skip direct DWD warnings.
    pub dwd_region_keywords: Vec<String>,
    /// How long before its start a DWD warning is posted.
    pub dwd_lead: Duration,
    /// Drop USGS events farther than this from ref_point. None = send all.
    pub max_distance_km: Option<f64>,
    pub poll_interval_secs: u64,
    /// USGS and GDACS, every [`QUAKE_EVERY`] rounds.
    pub quakes: bool,
    /// The bot's zone: the times in the warnings.
    pub zone: Zone,
}

/// USGS and GDACS are asked every this many rounds (30 minutes at the default 120 s).
pub(crate) const QUAKE_EVERY: u64 = 15;

/// Whether round `n` (from 0) asks USGS and GDACS.
pub(crate) fn quake_round(quakes: bool, n: u64) -> bool {
    quakes && n.is_multiple_of(QUAKE_EVERY)
}

pub async fn alert_loop(
    client: impl AlertRooms + Send + 'static,
    http: Http,
    db: Db,
    config: AlertConfig,
    alive: Alive,
) {
    let mut dwd_area_cache: HashMap<String, bool> = HashMap::new();
    let mut last_dwd_reconcile: Option<Instant> = None;

    alive.expect_every(Duration::from_secs(config.poll_interval_secs));
    let mut n: u64 = 0;
    loop {
        alive.tick();
        // The checks that failed this round, for the status file.
        let mut failed: Vec<FailedCheck> = Vec::new();
        let (ref_point, nina_ags) = match config.home.borrow().as_ref() {
            Some(home) => (Some(home.point()), home.nina_ags.clone()),
            None => (None, None),
        };
        if let Some(ref ags) = nina_ags {
            if let Err(e) = check_nina(&client, &http, &db, ags, config.zone).await {
                warn!("NINA check failed: {e:#}");
                failed.push(FailedCheck::new("NINA", &e));
            }
        }
        if !config.dwd_region_keywords.is_empty() {
            let reconcile_active_messages = last_dwd_reconcile
                .is_none_or(|last| last.elapsed() >= DWD_ACTIVE_RECONCILE_INTERVAL);
            if let Err(e) = check_dwd_weather_warnings(
                &client,
                &http,
                &db,
                &config.dwd_region_keywords,
                config.dwd_lead,
                ref_point,
                &mut dwd_area_cache,
                reconcile_active_messages,
                config.zone,
            )
            .await
            {
                warn!("DWD weather-warning check failed: {e:#}");
                failed.push(FailedCheck::new("DWD", &e));
            } else if reconcile_active_messages {
                last_dwd_reconcile = Some(Instant::now());
            }
        }
        if quake_round(config.quakes, n) {
            if let Err(e) = check_usgs(
                &client,
                &http,
                &db,
                ref_point,
                config.max_distance_km,
                config.zone,
            )
            .await
            {
                warn!("USGS check failed: {e:#}");
                failed.push(FailedCheck::new("USGS", &e));
            }
            if let Err(e) = check_gdacs(
                &client,
                &http,
                &db,
                ref_point,
                config.max_distance_km,
                config.zone,
            )
            .await
            {
                warn!("GDACS check failed: {e:#}");
                failed.push(FailedCheck::new("GDACS", &e));
            }
        }
        report_round(&alive, &failed);
        sleep(Duration::from_secs(config.poll_interval_secs)).await;
        n = n.wrapping_add(1);
    }
}

/// How long one request of a warning service may take.
const FETCH_TIMEOUT: Duration = Duration::from_secs(15);

/// `GET url` of a warning service (`what` names it in errors), with the bot's own User-Agent:
/// the answer when it is a success or `304 Not Modified`, else an error.
pub(super) async fn fetch_api(http: &Http, url: &str, what: &str) -> Result<Response> {
    let response = http
        .get_api(url, &[], FETCH_TIMEOUT)
        .await
        .map_err(|e| fetch_error(what, e))?;
    ensure_success(response, what)
}

/// A warning service that is down, which is no fault of the bot: it timed out, could not be
/// reached, or answered 5xx or 429 ([`is_outage`]).
#[derive(Debug)]
pub(super) struct Outage(String);

impl std::fmt::Display for Outage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Outage {}

/// Whether a check failed because its warning service is down ([`Outage`]). Everything else is
/// the bot's to fix and stays a failure: a 404 (the address may have moved for good), an answer
/// it cannot read, a URL it refuses.
pub(super) fn is_outage(error: &anyhow::Error) -> bool {
    error.chain().any(|e| e.is::<Outage>())
}

/// The error of a request to `what` that produced no answer.
pub(super) fn fetch_error(what: &str, error: FetchError) -> anyhow::Error {
    match error {
        FetchError::Timeout => Outage(format!("{what} fetch timed out")).into(),
        FetchError::Failed(why) => Outage(format!("{what} request failed: {why}")).into(),
        e => anyhow::anyhow!("{what} request failed: {e}"),
    }
}

/// `response` when it is a success, else an error naming `what` and the status.
pub(super) fn ensure_success(response: Response, what: &str) -> Result<Response> {
    if response.is_success() {
        return Ok(response);
    }
    let message = format!(
        "{what} answered HTTP {} ({})",
        response.status,
        response.content_type()
    );
    if response.status >= 500 || response.status == 429 {
        return Err(Outage(message).into());
    }
    bail!(message)
}

/// A check that failed in a round, for the status file.
struct FailedCheck {
    name: &'static str,
    reason: String,
    /// Its warning service is down ([`is_outage`]).
    outage: bool,
}

impl FailedCheck {
    fn new(name: &'static str, error: &anyhow::Error) -> Self {
        FailedCheck {
            name,
            reason: format!("{error:#}"),
            outage: is_outage(error),
        }
    }
}

/// A round of checks for the status file: ok when every check worked. A check that broke is a
/// failed round (naming those checks and the first error). When all that failed are services
/// that are down, the round is unavailable: another service's outage, which never makes the bot
/// unhealthy (the DWD's file answered 503 for some minutes on 2026-12-11).
fn report_round(alive: &Alive, failed: &[FailedCheck]) {
    if failed.is_empty() {
        alive.ok();
        return;
    }
    let broken: Vec<&FailedCheck> = failed.iter().filter(|f| !f.outage).collect();
    let names = |checks: &[&FailedCheck]| {
        let names: Vec<&str> = checks.iter().map(|f| f.name).collect();
        names.join(", ")
    };
    match broken.first() {
        Some(first) => alive.failed(format!("{} check failed: {}", names(&broken), first.reason)),
        None => {
            let down: Vec<&FailedCheck> = failed.iter().collect();
            alive.unavailable(format!("{} is down: {}", names(&down), down[0].reason));
        }
    }
}
