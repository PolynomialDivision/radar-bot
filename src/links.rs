//! A digest entry's link to a social platform, shown on the operator's privacy frontend
//! (`[links]`, the keys of link-bot's). Only what a digest shows changes: the stored item and
//! the search for duplicates keep the link the source gave.
//!
//! With `[links.share]` such an address is a share link where the operator's gate makes one
//! ([`mxbot_common::share`]): one text goes to every room of the digest, so only when each of
//! them may have it.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use mxbot_common::{
    frontends::{self, Frontend, Instance, Platform, Url},
    share::{ShareConfig, Sharing},
};
use serde::Deserialize;

/// `[links]` as written.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LinksConfig {
    #[serde(default)]
    services: BTreeMap<Platform, ServiceConfig>,
    /// The operator's share gate, for frontends behind a login; none: plain addresses only.
    share: Option<ShareConfig>,
}

/// `[links.services.<platform>]` as written.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceConfig {
    /// The software; its routes are known.
    frontend: Frontend,
    /// The instance's origin.
    url: String,
}

/// `[links]`, checked: the operator's frontends by platform, and the share gate.
#[derive(Clone, Debug, Default)]
pub(crate) struct Links {
    services: BTreeMap<Platform, Instance>,
    pub(crate) share: Option<Sharing>,
}

impl LinksConfig {
    /// The configuration checked; an error names what is wrong and where.
    pub(crate) fn checked(&self) -> Result<Links> {
        let services = self
            .services
            .iter()
            .map(|(platform, service)| {
                let instance = Instance::new(*platform, service.frontend, &service.url)
                    .with_context(|| format!("[links.services.{}]", platform.key()))?;
                Ok((*platform, instance))
            })
            .collect::<Result<_>>()?;
        let share = self.share.as_ref().map(ShareConfig::checked).transpose()?;
        Ok(Links { services, share })
    }
}

impl Links {
    /// Where the operator's frontend shows what `link` points at; `None`: no link to a known
    /// platform, no frontend configured for it, or one without a page for this.
    pub(crate) fn on_frontend(&self, link: &str) -> Option<Url> {
        let content = frontends::recognise(&Url::parse(link.trim()).ok()?)?;
        self.services.get(&content.platform())?.address(&content)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn links(toml: &str) -> Result<Links> {
        toml::from_str::<LinksConfig>(toml)?.checked()
    }

    const SERVICES: &str = r#"
        [services.bluesky]
        frontend = "skylib"
        url = "https://sky.example.org"

        [services.reddit]
        frontend = "redlib"
        url = "https://rd.example.org"
    "#;

    #[test]
    fn a_link_is_shown_on_the_frontend_of_its_platform() {
        let links = links(SERVICES).unwrap();
        for (link, expected) in [
            (
                "https://bsky.app/profile/someone.example/post/3labcdefgh2k",
                Some("https://sky.example.org/profile/someone.example/post/3labcdefgh2k"),
            ),
            (
                " https://www.reddit.com/r/frogs/comments/1abcde/a_title/?utm_source=share",
                Some("https://rd.example.org/r/frogs/comments/1abcde"),
            ),
            // no page for it on the frontend, no frontend for the platform, no platform, no link
            ("https://bsky.app/profile/someone.example/feed/frogs", None),
            ("https://www.instagram.com/p/ABC123/", None),
            ("https://example.org/news/1", None),
            ("https://sky.example.org/profile/someone.example", None),
            ("javascript:alert(1)", None),
            ("", None),
        ] {
            assert_eq!(
                links.on_frontend(link).as_ref().map(Url::as_str),
                expected,
                "{link}"
            );
        }
        let none = Links::default();
        assert_eq!(none.on_frontend("https://redd.it/1abcde"), None);
    }

    #[test]
    fn what_is_wrong_is_refused_with_its_place() {
        for (toml, says) in [
            (
                SERVICES.replace("skylib", "redlib"),
                "[links.services.bluesky]: frontend",
            ),
            (
                SERVICES.replace("https://sky", "sky"),
                "[links.services.bluesky]: url",
            ),
            (
                SERVICES.replace("rd.example.org", "www.reddit.com"),
                "platform itself",
            ),
            (
                SERVICES.replace("services.reddit", "services.myspace"),
                "unknown variant",
            ),
            // when a link is answered is link-bot's matter
            (format!("{SERVICES}\nmode = \"automatic\""), "unknown field"),
            (format!("max_links = 5\n{SERVICES}"), "unknown field"),
            (
                format!("{SERVICES}\n[share]\nurl = \"http://gate\"\ntoken = \" \"\nrooms = []"),
                "[links.share] token",
            ),
        ] {
            let error = format!("{:#}", links(&toml).unwrap_err());
            assert!(error.contains(says), "{toml}\n→ {error}");
        }
    }
}
