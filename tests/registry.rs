//! The provider registry (ADR-1660) and the other upstream knobs, read from
//! the environment with no compiled-in default (ADR-0569). Plan § R2.
//!
//! Every case goes through `Registry::from_lookup`, the same function `main`
//! calls over the process environment, so no test here sets a process-global
//! variable.

use std::time::Duration;

use yadgar_recall::registry::{provider_prefix, Registry, RANK_DOCUMENT_CAP};

/// One complete, valid environment for `providers`, every upstream cleartext.
fn env(providers: &[&str]) -> Vec<(String, String)> {
    let mut vars = vec![("RECALL_PROVIDERS".to_string(), providers.join(","))];
    for name in providers {
        let prefix = provider_prefix(name);
        vars.extend(upstream(&prefix));
        vars.push((format!("{prefix}_WANTS_EMBEDDING"), "0".to_string()));
    }
    vars.extend(upstream("RANK"));
    vars.extend(upstream("TAG"));
    vars.push(("RECALL_PROVIDER_LIMIT".to_string(), "50".to_string()));
    vars.push((
        "RECALL_RANK_RESERVE_MILLISECONDS".to_string(),
        "6570".to_string(),
    ));
    vars
}

fn upstream(prefix: &str) -> Vec<(String, String)> {
    vec![
        (format!("{prefix}_HOST"), "127.0.0.1".to_string()),
        (format!("{prefix}_PORT"), "50052".to_string()),
        (
            format!("{prefix}_REQUEST_TIMEOUT_SECONDS"),
            "15".to_string(),
        ),
        (format!("{prefix}_TLS_ENABLED"), "0".to_string()),
    ]
}

fn without(mut vars: Vec<(String, String)>, key: &str) -> Vec<(String, String)> {
    let before = vars.len();
    vars.retain(|(k, _)| k != key);
    assert_eq!(vars.len(), before - 1, "{key} is in the rig's environment");
    vars
}

fn with(mut vars: Vec<(String, String)>, key: &str, value: &str) -> Vec<(String, String)> {
    vars.retain(|(k, _)| k != key);
    vars.push((key.to_string(), value.to_string()));
    vars
}

fn read(vars: &[(String, String)]) -> Result<Registry, String> {
    Registry::from_lookup(|key| vars.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
}

fn refusal(vars: &[(String, String)], what: &str) -> String {
    match read(vars) {
        Ok(_) => panic!("{what}: the registry must refuse"),
        Err(e) => e,
    }
}

#[test]
fn the_complete_environment_is_accepted_in_registration_order() {
    let registry = read(&env(&["wiki", "memory"])).expect("a valid environment");
    let names: Vec<&str> = registry.providers.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["wiki", "memory"], "order is registration order");
    assert_eq!(registry.provider_limit, 50);
    assert_eq!(registry.rank_reserve, Duration::from_millis(6570));
    assert_eq!(registry.rank.prefix, "RANK");
    assert_eq!(registry.tag.prefix, "TAG");
    assert_eq!(registry.providers[1].upstream.prefix, "PROVIDER_MEMORY");
    assert_eq!(registry.providers[1].upstream.port, 50052);
    assert_eq!(
        registry.providers[1].upstream.request_timeout,
        Duration::from_secs(15)
    );
    assert!(registry.providers[1].upstream.tls.is_none());
}

#[test]
fn a_dash_in_a_name_becomes_an_underscore_in_its_prefix() {
    assert_eq!(provider_prefix("memory"), "PROVIDER_MEMORY");
    assert_eq!(provider_prefix("code-graph"), "PROVIDER_CODE_GRAPH");
    let registry = read(&env(&["code-graph"])).expect("a dashed name is valid");
    assert_eq!(registry.providers[0].upstream.prefix, "PROVIDER_CODE_GRAPH");
}

#[test]
fn recall_providers_unset_or_empty_refuses_naming_it() {
    let line = refusal(&without(env(&["memory"]), "RECALL_PROVIDERS"), "unset");
    assert!(line.contains("RECALL_PROVIDERS"), "{line}");
    for empty in ["", " ", ","] {
        let line = refusal(&with(env(&["memory"]), "RECALL_PROVIDERS", empty), empty);
        assert!(line.contains("RECALL_PROVIDERS"), "{empty:?}: {line}");
    }
}

#[test]
fn each_provider_variable_unset_refuses_naming_it() {
    for key in [
        "PROVIDER_MEMORY_HOST",
        "PROVIDER_MEMORY_PORT",
        "PROVIDER_MEMORY_REQUEST_TIMEOUT_SECONDS",
        "PROVIDER_MEMORY_TLS_ENABLED",
    ] {
        let line = refusal(&without(env(&["memory"]), key), key);
        assert!(line.contains(key), "{key} unset: {line}");
    }
}

#[test]
fn a_duplicate_an_upper_case_or_a_33_character_name_refuses_naming_it() {
    let long = "a".repeat(33);
    for (list, bad) in [
        ("memory,memory", "memory"),
        ("Memory", "Memory"),
        (long.as_str(), long.as_str()),
        ("memory,", ""),
        ("1memory", "1memory"),
        ("mem_ory", "mem_ory"),
    ] {
        let vars = with(env(&["memory"]), "RECALL_PROVIDERS", list);
        let line = refusal(&vars, list);
        assert!(line.contains("RECALL_PROVIDERS"), "{list}: {line}");
        assert!(
            line.contains(&format!("{bad:?}")),
            "{list}: names {bad:?}: {line}"
        );
    }
    let longest = "a".repeat(32);
    read(&env(&[longest.as_str()])).expect("a 32-character name is valid");
}

#[test]
fn each_rank_tag_and_bound_variable_unset_refuses_naming_it() {
    for key in [
        "RANK_HOST",
        "RANK_PORT",
        "RANK_REQUEST_TIMEOUT_SECONDS",
        "RANK_TLS_ENABLED",
        "RECALL_PROVIDER_LIMIT",
        "RECALL_RANK_RESERVE_MILLISECONDS",
        "TAG_HOST",
        "TAG_PORT",
        "TAG_REQUEST_TIMEOUT_SECONDS",
        "TAG_TLS_ENABLED",
    ] {
        let line = refusal(&without(env(&["memory"]), key), key);
        assert!(line.contains(key), "{key} unset: {line}");
    }
}

#[test]
fn five_providers_at_fifty_refuse_naming_ranks_cap_and_four_or_five_at_forty_do_not() {
    assert_eq!(RANK_DOCUMENT_CAP, 200);
    let five = ["a", "b", "c", "d", "e"];
    let line = refusal(&env(&five), "5 x 50");
    assert!(line.contains("RECALL_PROVIDERS"), "{line}");
    assert!(line.contains("RECALL_PROVIDER_LIMIT"), "{line}");
    assert!(line.contains('5'), "names the provider count: {line}");
    assert!(line.contains("50"), "names the limit: {line}");
    assert!(line.contains("200"), "names rank's cap: {line}");

    read(&env(&five[..4])).expect("4 x 50 = 200 is within rank's cap");
    read(&with(env(&five), "RECALL_PROVIDER_LIMIT", "40")).expect("5 x 40 = 200 is within");
}

#[test]
fn out_of_range_values_refuse_naming_the_variable() {
    for (key, value) in [
        ("PROVIDER_MEMORY_REQUEST_TIMEOUT_SECONDS", "13"),
        ("RANK_REQUEST_TIMEOUT_SECONDS", "60"),
        ("TAG_REQUEST_TIMEOUT_SECONDS", "13"),
        ("RECALL_PROVIDER_LIMIT", "51"),
        ("RECALL_PROVIDER_LIMIT", "0"),
        ("RECALL_PROVIDER_LIMIT", "x"),
        ("RECALL_RANK_RESERVE_MILLISECONDS", "10001"),
        ("RECALL_RANK_RESERVE_MILLISECONDS", "-1"),
        ("PROVIDER_MEMORY_PORT", "70000"),
        ("RANK_PORT", "0"),
        ("PROVIDER_MEMORY_TLS_ENABLED", "true"),
    ] {
        let line = refusal(
            &with(env(&["memory"]), key, value),
            &format!("{key}={value}"),
        );
        assert!(line.contains(key), "{key}={value}: {line}");
    }
}

#[test]
fn the_inclusive_bounds_are_accepted() {
    for (key, value) in [
        ("PROVIDER_MEMORY_REQUEST_TIMEOUT_SECONDS", "14"),
        ("RANK_REQUEST_TIMEOUT_SECONDS", "59"),
        ("RECALL_PROVIDER_LIMIT", "1"),
        ("RECALL_RANK_RESERVE_MILLISECONDS", "0"),
        ("RECALL_RANK_RESERVE_MILLISECONDS", "10000"),
    ] {
        read(&with(env(&["memory"]), key, value))
            .unwrap_or_else(|e| panic!("{key}={value} is in range: {e}"));
    }
}

#[test]
fn a_provider_not_in_the_list_is_not_read() {
    // `PROVIDER_WIKI_*` is absent: only the listed providers are required.
    let registry = read(&env(&["memory"])).expect("valid");
    assert_eq!(registry.providers.len(), 1);
}

#[test]
fn a_provider_dialled_over_tls_carries_its_own_bundle() {
    let vars = with(
        with(env(&["memory"]), "PROVIDER_MEMORY_TLS_ENABLED", "1"),
        "PROVIDER_MEMORY_TLS_CA_FILE",
        "/var/run/config/provider-memory-ca/ca.pem",
    );
    let registry = read(&vars).expect("valid");
    let tls = registry.providers[0].upstream.tls.as_ref().expect("TLS on");
    assert_eq!(
        tls.ca_file(),
        std::path::Path::new("/var/run/config/provider-memory-ca/ca.pem")
    );
    assert!(registry.rank.tls.is_none(), "rank's flag is its own");
}

/// ADR-0845: an unset `_TLS_ENABLED` refusal names the variable AND the chart
/// key that renders it, as the timeout refusal does.
#[test]
fn an_unset_tls_flag_refuses_naming_the_variable_and_the_chart_key() {
    for (key, chart) in [
        (
            "PROVIDER_MEMORY_TLS_ENABLED",
            "providers.memory.tls.enabled",
        ),
        ("RANK_TLS_ENABLED", "rank.tls.enabled"),
        ("TAG_TLS_ENABLED", "tag.tls.enabled"),
    ] {
        let line = refusal(&without(env(&["memory"]), key), key);
        assert!(line.contains(key), "{key}: {line}");
        assert!(
            line.contains(&format!("`{chart}`")),
            "{key} names {chart}: {line}"
        );
    }
}
