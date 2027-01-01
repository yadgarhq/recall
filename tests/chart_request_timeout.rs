//! Each upstream's `requestTimeoutSeconds` in the chart — `providers.memory`,
//! `rank` and `tag` (recall R2) — is bounded by the dial this binary pins, and
//! this is where that bound stops being a comment (ADR-0925 Q-C1, ledger 1490).
//!
//! `chart/values.schema.json` states a `minimum` and a `maximum`; `yadgar_dial`
//! states the same two numbers as `min_request_timeout()` and
//! `max_request_timeout()`. Nothing held them together: bump the pin to a dial
//! that widens or narrows the range, and the chart would admit a value the
//! binary refuses at boot, or refuse one the binary accepts. This test reds on
//! that bump, beside the two numbers it compares.
//!
//! Every number is also pinned by a LITERAL (ADR-0599), so a change to the
//! constant and the schema together is still a deliberate edit here.

use std::path::PathBuf;

use serde_json::Value;

/// The upstream blocks, as key paths, with the variable prefix each renders
/// under.
const BLOCKS: [(&[&str], &str); 4] = [
    (&["providers", "memory"], "PROVIDER"),
    (&["rank"], "RANK"),
    (&["tag"], "TAG"),
    (&["embed"], "EMBED"),
];

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn block<'a>(root: &'a Value, path: &[&str]) -> &'a Value {
    let mut node = root;
    for step in path {
        node = &node["properties"][step];
    }
    assert!(node.is_object(), "no `{}` block", path.join("."));
    node
}

#[test]
fn every_upstream_timeout_is_required_and_bounded_by_the_dial() {
    let schema: Value = serde_json::from_str(&read("chart/values.schema.json"))
        .expect("chart/values.schema.json must be valid JSON");
    for (path, _) in BLOCKS {
        let key = path.join(".");
        let node = block(&schema, path);
        assert!(
            node["required"]
                .as_array()
                .is_some_and(|r| r.iter().any(|k| k == "requestTimeoutSeconds")),
            "`{key}.requestTimeoutSeconds` must be `required`: the binary has no default \
             (ADR-0569)"
        );
        let property = &node["properties"]["requestTimeoutSeconds"];
        assert_eq!(property["type"], "integer", "{key}");
        assert!(
            property.get("default").is_none(),
            "{key}: no schema default"
        );
        let minimum = property["minimum"].as_u64().expect("`minimum` must be set");
        let maximum = property["maximum"].as_u64().expect("`maximum` must be set");
        assert_eq!(
            minimum,
            yadgar_dial::min_request_timeout().as_secs(),
            "{key}: the chart's minimum is not the floor the pinned dial refuses below"
        );
        assert_eq!(
            maximum,
            yadgar_dial::max_request_timeout().as_secs(),
            "{key}: the chart's maximum is not the ceiling the pinned dial refuses above"
        );
        assert_eq!(
            minimum, 14,
            "the floor moved; see the dial's keepalive derivation"
        );
        assert_eq!(
            maximum, 59,
            "the ceiling moved; it sits below the 60s ingress idle timeout"
        );
    }
}

/// Every `requestTimeoutSeconds:` line in `values.yaml`, with the key path of
/// the blocks it sits in (by indentation). Comments and blank lines are
/// skipped.
fn values_timeouts() -> Vec<(Vec<String>, String)> {
    let mut stack: Vec<(usize, String)> = Vec::new();
    let mut found = Vec::new();
    for line in read("chart/values.yaml").lines() {
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = line.len() - trimmed.len();
        stack.retain(|(i, _)| *i < indent);
        let Some((key, rest)) = trimmed.split_once(':') else {
            continue;
        };
        let value = rest.split('#').next().unwrap_or_default().trim();
        if key == "requestTimeoutSeconds" {
            found.push((
                stack.iter().map(|(_, k)| k.clone()).collect(),
                value.to_string(),
            ));
        } else if value.is_empty() {
            stack.push((indent, key.to_string()));
        }
    }
    found
}

/// The plan's "Request bounds": each inner hop defaults to 15 — strictly below
/// the gateway's 16 for its hop to recall, so each hop times out before its
/// caller, and inside dial's range.
#[test]
fn every_upstream_default_is_15_and_inside_the_bounds() {
    let found = values_timeouts();
    assert_eq!(
        found.len(),
        BLOCKS.len(),
        "one default per upstream: {found:?}"
    );
    for (path, _) in BLOCKS {
        let (_, raw) = found
            .iter()
            .find(|(p, _)| p.iter().map(String::as_str).eq(path.iter().copied()))
            .unwrap_or_else(|| panic!("{} has no default: {found:?}", path.join(".")));
        let default: u64 = raw
            .parse()
            .unwrap_or_else(|why| panic!("`{raw}` is not an integer: {why}"));
        assert_eq!(default, 15, "{}: the planned default moved", path.join("."));
        assert!(
            (yadgar_dial::min_request_timeout().as_secs()
                ..=yadgar_dial::max_request_timeout().as_secs())
                .contains(&default),
            "the chart default is outside the range the binary accepts"
        );
        assert!(
            default < 16,
            "each hop must time out strictly before the gateway's 16s"
        );
    }
}

#[test]
fn the_deployment_renders_each_variable_from_its_block() {
    let deployment = read("chart/templates/deployment.yaml");
    let at = deployment
        .find("- name: {{ $u.prefix }}_REQUEST_TIMEOUT_SECONDS")
        .expect("deployment.yaml must render <PREFIX>_REQUEST_TIMEOUT_SECONDS for each upstream");
    let next: String = deployment[at..]
        .lines()
        .take(2)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        next.contains("$u.block.requestTimeoutSeconds"),
        "<PREFIX>_REQUEST_TIMEOUT_SECONDS is not rendered from the block's \
         `requestTimeoutSeconds`: {next}"
    );
    for (_, prefix) in BLOCKS {
        assert!(
            deployment.contains(&format!("\"{prefix}")),
            "the upstream list in deployment.yaml names no `{prefix}` prefix"
        );
    }
}
