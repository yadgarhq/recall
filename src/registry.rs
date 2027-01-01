//! The provider registry (ADR-1660) and every other upstream knob recall reads
//! at boot.
//!
//! ADR-1660: "recall reads its provider list from its Helm values", "Adding or
//! removing a provider is a values PR plus a rollout", and "No runtime
//! registration protocol exists." The chart renders the values as environment
//! (plan § "The provider registry"):
//!
//! - `RECALL_PROVIDERS`: comma-separated names, each matching
//!   `[a-z][a-z0-9-]{0,31}`, non-empty, no duplicates. The order is the
//!   registration order.
//! - For each name `<n>`, upper-cased with `-` mapped to `_`:
//!   `PROVIDER_<N>_HOST`, `_PORT`, `_REQUEST_TIMEOUT_SECONDS` and the TLS set
//!   (`_TLS_ENABLED`, `_TLS_CA_FILE`, `_TLS_DOMAIN`, `_TLS_CLIENT_CERT_FILE`,
//!   `_TLS_CLIENT_KEY_FILE`; ADR-0845).
//! - `PROVIDER_<N>_WANTS_EMBEDDING`, exactly `1` or `0` (R4, ADR-1660): whether
//!   the provider gets the query vector (ADR-1664).
//! - `RANK_*` and `TAG_*` in the same shape (`tag` is an upstream for steps 2a
//!   and 6a, ADR-1799).
//! - `EMBED_*` in the same shape, read ONLY when at least one provider wants an
//!   embedding (R4): with none, `recall` never dials `embed`, so it reads no
//!   `EMBED_*` and nothing needs rendering for it.
//! - `RECALL_PROVIDER_LIMIT` (1-50) and `RECALL_RANK_RESERVE_MILLISECONDS`
//!   (0-10000; ADR-1663, default 6570 from R0).
//!
//! **EVERY VARIABLE IS REQUIRED, WITH NO COMPILED-IN DEFAULT (ADR-0569).** A
//! refusal names the variable. The request timeouts go through
//! `yadgar_dial::request_timeout_from_lookup`, so their range is dial's
//! (14..=59) and nothing here restates it.
//!
//! **THE PRODUCT OF THE PROVIDER COUNT AND THE PER-PROVIDER CAP IS BOUNDED BY
//! `rank`'s 200-DOCUMENT CAP** (plan § Rank: "`recall` refuses to boot when its
//! provider count times `RECALL_PROVIDER_LIMIT` passes 200"). The union recall
//! sends to `Rerank` can then never pass it.

use std::time::Duration;

use crate::upstream::{TlsConfigError, UpstreamTls};

/// The variable that lists the providers.
pub const RECALL_PROVIDERS: &str = "RECALL_PROVIDERS";

/// The per-provider candidate cap (`providerLimit`).
pub const RECALL_PROVIDER_LIMIT: &str = "RECALL_PROVIDER_LIMIT";

/// The time kept back from the fan-out for `rank` (`rank.reserveMilliseconds`).
pub const RECALL_RANK_RESERVE_MILLISECONDS: &str = "RECALL_RANK_RESERVE_MILLISECONDS";

/// The most documents one `Rerank` takes (plan § Rank, `rank`'s refusal above it).
pub const RANK_DOCUMENT_CAP: u64 = 200;

/// The largest `RECALL_PROVIDER_LIMIT` (the schema's `maximum`).
pub const PROVIDER_LIMIT_MAX: u64 = 50;

/// The largest `RECALL_RANK_RESERVE_MILLISECONDS` (the schema's `maximum`).
pub const RANK_RESERVE_MAX_MILLISECONDS: u64 = 10_000;

/// The longest provider name: `[a-z][a-z0-9-]{0,31}`.
pub const PROVIDER_NAME_MAX: usize = 32;

/// One upstream's address, request ceiling and transport, read under `prefix`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamConfig {
    /// The variable prefix: `PROVIDER_<N>`, `RANK` or `TAG`.
    pub prefix: String,
    pub host: String,
    pub port: u16,
    /// The ceiling on one call to this upstream (ADR-0925, ADR-1019).
    pub request_timeout: Duration,
    /// `None` is the explicit cleartext answer (`<PREFIX>_TLS_ENABLED=0`).
    pub tls: Option<UpstreamTls>,
}

/// One registered provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provider {
    pub name: String,
    pub upstream: UpstreamConfig,
    /// `PROVIDER_<N>_WANTS_EMBEDDING=1`: this provider gets the query vector
    /// and its checkpoint digest (ADR-1664, R4).
    pub wants_embedding: bool,
}

/// Everything recall reads about its upstreams, validated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registry {
    /// In registration order (`RECALL_PROVIDERS`).
    pub providers: Vec<Provider>,
    pub provider_limit: u32,
    pub rank: UpstreamConfig,
    pub rank_reserve: Duration,
    pub tag: UpstreamConfig,
    /// `embed` (`EMBED_*`), read only when a provider wants an embedding: `None`
    /// exactly when none does.
    pub embed: Option<UpstreamConfig>,
}

/// The variable prefix of provider `name`: `PROVIDER_` and the name
/// upper-cased, with `-` mapped to `_`.
pub fn provider_prefix(name: &str) -> String {
    format!("PROVIDER_{}", name.to_ascii_uppercase().replace('-', "_"))
}

/// A required variable: absent and empty refuse with different sentences.
fn required(lookup: &impl Fn(&str) -> Option<String>, key: &str) -> Result<String, String> {
    match lookup(key) {
        Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
        Some(_) => Err(format!(
            "{key} is set but EMPTY. It has no compiled-in default (ADR-0569), so there is \
             nothing to fall back to. The chart renders it; a values override that nulls it \
             produces exactly this."
        )),
        None => Err(format!(
            "{key} is NOT SET. It has no compiled-in default (ADR-0569): this process reads \
             it from the environment alone and refuses to start rather than invent a value. \
             The chart renders it."
        )),
    }
}

/// A required whole number in `min..=max`.
fn number(
    lookup: &impl Fn(&str) -> Option<String>,
    key: &str,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    let raw = required(lookup, key)?;
    match raw.parse::<u64>() {
        Ok(value) if (min..=max).contains(&value) => Ok(value),
        _ => Err(format!(
            "{key} must be a whole number from {min} to {max} and is {raw:?}"
        )),
    }
}

/// A required `0` or `1`.
fn flag(lookup: &impl Fn(&str) -> Option<String>, key: &str) -> Result<bool, String> {
    match required(lookup, key)?.as_str() {
        "1" => Ok(true),
        "0" => Ok(false),
        other => Err(format!(
            "{key} must be \"1\" or \"0\" and is {other:?}. It has no compiled-in default \
             (ADR-0569); the chart renders it from `providers.<name>.wantsEmbedding`."
        )),
    }
}

/// Is `name` a valid provider name: `[a-z][a-z0-9-]{0,31}`?
fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some('a'..='z'))
        && name.len() <= PROVIDER_NAME_MAX
        && chars.all(|c| matches!(c, 'a'..='z' | '0'..='9' | '-'))
}

/// Parse `RECALL_PROVIDERS`: non-empty, every name valid, no duplicates.
pub fn provider_names(lookup: &impl Fn(&str) -> Option<String>) -> Result<Vec<String>, String> {
    let raw = required(lookup, RECALL_PROVIDERS)?;
    let mut names: Vec<String> = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if !valid_name(entry) {
            return Err(format!(
                "{RECALL_PROVIDERS} holds {entry:?}, which is not a provider name. A name \
                 matches [a-z][a-z0-9-]{{0,31}}: a lower-case letter, then at most 31 \
                 lower-case letters, digits or dashes. The chart renders this list from \
                 `providerOrder` (ADR-1660)."
            ));
        }
        if names.iter().any(|n| n == entry) {
            return Err(format!(
                "{RECALL_PROVIDERS} names {entry:?} twice. Each provider is registered once; \
                 the chart renders this list from `providerOrder` (ADR-1660)."
            ));
        }
        names.push(entry.to_string());
    }
    Ok(names)
}

impl UpstreamConfig {
    /// Read one upstream under `prefix`; `chart_block` is the values key that
    /// renders it, named in a timeout refusal.
    pub fn from_lookup(
        lookup: &impl Fn(&str) -> Option<String>,
        prefix: &str,
        chart_block: &str,
    ) -> Result<Self, String> {
        let host = required(lookup, &format!("{prefix}_HOST"))?;
        let port = number(lookup, &format!("{prefix}_PORT"), 1, 65_535)? as u16;
        let request_timeout = yadgar_dial::request_timeout_from_lookup(
            lookup,
            &format!("{prefix}_REQUEST_TIMEOUT_SECONDS"),
            &format!("{chart_block}.requestTimeoutSeconds"),
        )
        .map_err(|e| e.to_string())?;
        // ADR-0845: the refusal names the variable AND the chart key that
        // renders it, as the timeout refusal above does.
        let tls = UpstreamTls::from_lookup(prefix, lookup).map_err(|e| match e {
            TlsConfigError::EnabledNotBoolean(..) => {
                format!("{e} For this upstream that key is `{chart_block}.tls.enabled`.")
            }
            other => other.to_string(),
        })?;
        Ok(Self {
            prefix: prefix.to_string(),
            host,
            port,
            request_timeout,
            tls,
        })
    }
}

impl Registry {
    /// Read and validate the registry through `lookup`. The order of the reads
    /// is the order of the refusals: the list, each provider, `rank`, the two
    /// bounds, the cap product, `tag`, then `embed` when a provider wants it.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let names = provider_names(&lookup)?;
        let mut providers = Vec::with_capacity(names.len());
        for name in names {
            let upstream = UpstreamConfig::from_lookup(
                &lookup,
                &provider_prefix(&name),
                &format!("providers.{name}"),
            )?;
            let wants_embedding = flag(
                &lookup,
                &format!("{}_WANTS_EMBEDDING", provider_prefix(&name)),
            )?;
            providers.push(Provider {
                name,
                upstream,
                wants_embedding,
            });
        }

        let rank = UpstreamConfig::from_lookup(&lookup, "RANK", "rank")?;
        let provider_limit = number(&lookup, RECALL_PROVIDER_LIMIT, 1, PROVIDER_LIMIT_MAX)?;
        let reserve = number(
            &lookup,
            RECALL_RANK_RESERVE_MILLISECONDS,
            0,
            RANK_RESERVE_MAX_MILLISECONDS,
        )?;
        check_rank_cap(providers.len() as u64, provider_limit)?;
        let tag = UpstreamConfig::from_lookup(&lookup, "TAG", "tag")?;
        let embed = if providers.iter().any(|p| p.wants_embedding) {
            Some(UpstreamConfig::from_lookup(&lookup, "EMBED", "embed")?)
        } else {
            None
        };

        Ok(Self {
            providers,
            provider_limit: provider_limit as u32,
            rank,
            rank_reserve: Duration::from_millis(reserve),
            tag,
            embed,
        })
    }

    /// [`Registry::from_lookup`] over the process environment.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// The provider names, in registration order.
    pub fn names(&self) -> Vec<&str> {
        self.providers.iter().map(|p| p.name.as_str()).collect()
    }

    /// Every upstream's transport, for the watch set: the providers in order,
    /// then `rank`, then `tag`, then `embed` when it is read (ADR-0523).
    pub fn tls(&self) -> Vec<Option<&UpstreamTls>> {
        self.providers
            .iter()
            .map(|p| &p.upstream)
            .chain([&self.rank, &self.tag])
            .chain(self.embed.as_ref())
            .map(|u| u.tls.as_ref())
            .collect()
    }
}

/// Refuse a provider count and cap whose product passes rank's cap. `count`
/// is at least 1: `RECALL_PROVIDERS` is never empty.
fn check_rank_cap(count: u64, provider_limit: u64) -> Result<(), String> {
    let documents = count * provider_limit;
    if documents <= RANK_DOCUMENT_CAP {
        return Ok(());
    }
    Err(format!(
        "{RECALL_PROVIDERS} names {count} providers and {RECALL_PROVIDER_LIMIT} is \
         {provider_limit}, so one call could send {documents} documents to rank, which \
         takes at most {RANK_DOCUMENT_CAP} (rank's document cap). Lower `providerLimit` to \
         at most {} or register fewer providers.",
        RANK_DOCUMENT_CAP / count,
    ))
}
