//! The binary's boot (plan § R2): every registry and upstream knob is required,
//! the dials are lazy, the health service answers SERVING, and `Recall` is
//! served (R3).
//!
//! These cases run the real binary. `tests/registry.rs` holds the same refusals
//! at the function `main` calls; this file proves `main` calls it, and that the
//! refusal reaches the operator as the `Error: ` line.

mod support;

use support::{cleartext_env, mountinfo, run_to_exit, Booted};
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;
use yadgar_recall::pb::yadgar::common::v1::Scope;
use yadgar_recall::pb::yadgar::recall::v1::recall_service_client::RecallServiceClient;
use yadgar_recall::pb::yadgar::recall::v1::RecallRequest;

/// Every variable the registry reads for one provider, `rank` and `tag`.
const REQUIRED: [&str; 16] = [
    "RECALL_PROVIDERS",
    "PROVIDER_MEMORY_HOST",
    "PROVIDER_MEMORY_PORT",
    "PROVIDER_MEMORY_REQUEST_TIMEOUT_SECONDS",
    "PROVIDER_MEMORY_TLS_ENABLED",
    "PROVIDER_MEMORY_WANTS_EMBEDDING",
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
];

fn refusal_line(vars: &[(&str, &str)], what: &str) -> String {
    let (status, output) = run_to_exit(vars);
    assert!(!status.success(), "{what}: the boot must refuse");
    output
        .lines()
        .rfind(|l| l.starts_with("Error: "))
        .unwrap_or_else(|| panic!("{what}: no `Error: ` line in {output}"))
        .to_string()
}

fn with<'a>(key: &'a str, value: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut vars = cleartext_env();
    vars.retain(|(k, _)| *k != key);
    vars.push((key, value));
    vars
}

#[test]
fn each_registry_and_upstream_variable_unset_refuses_the_boot_naming_it() {
    for key in REQUIRED {
        let mut vars = cleartext_env();
        let before = vars.len();
        vars.retain(|(k, _)| *k != key);
        assert_eq!(vars.len(), before - 1, "{key} is in the rig's environment");
        let line = refusal_line(&vars, key);
        assert!(
            line.contains(key),
            "{key} unset: the refusal names it: {line}"
        );
    }
}

#[test]
fn an_empty_provider_list_refuses_naming_it() {
    let line = refusal_line(&with("RECALL_PROVIDERS", ""), "empty");
    assert!(line.contains("RECALL_PROVIDERS"), "{line}");
}

#[test]
fn a_bad_provider_entry_refuses_naming_it() {
    let long = "a".repeat(33);
    for (list, bad) in [
        ("memory,memory", "memory"),
        ("Memory", "Memory"),
        (long.as_str(), long.as_str()),
    ] {
        let line = refusal_line(&with("RECALL_PROVIDERS", list), list);
        assert!(
            line.contains(&format!("{bad:?}")),
            "{list}: names {bad:?}: {line}"
        );
    }
}

#[test]
fn out_of_range_values_refuse_the_boot_naming_the_variable() {
    for (key, value) in [
        ("PROVIDER_MEMORY_REQUEST_TIMEOUT_SECONDS", "13"),
        ("RANK_REQUEST_TIMEOUT_SECONDS", "60"),
        ("RECALL_PROVIDER_LIMIT", "51"),
        ("RECALL_RANK_RESERVE_MILLISECONDS", "10001"),
    ] {
        let line = refusal_line(&with(key, value), &format!("{key}={value}"));
        assert!(
            line.contains(key),
            "{key}={value}: the refusal names it: {line}"
        );
    }
}

/// Five providers at the cap of 50 is 250 documents, past rank's 200; four
/// at 50 is exactly 200, and boots.
#[test]
fn five_providers_at_fifty_refuse_naming_both_values_and_ranks_cap_and_four_boot() {
    let names = ["memory", "a", "b", "c", "d"];
    let keys: Vec<(String, String)> = names[1..]
        .iter()
        .flat_map(|n| {
            let p = format!("PROVIDER_{}", n.to_uppercase());
            [
                (format!("{p}_HOST"), "127.0.0.1".to_string()),
                (format!("{p}_PORT"), "50052".to_string()),
                (format!("{p}_REQUEST_TIMEOUT_SECONDS"), "15".to_string()),
                (format!("{p}_TLS_ENABLED"), "0".to_string()),
                (format!("{p}_WANTS_EMBEDDING"), "0".to_string()),
            ]
        })
        .collect();
    let list = names.join(",");
    let mut vars = with("RECALL_PROVIDERS", &list);
    vars.extend(keys.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let line = refusal_line(&vars, "5 x 50");
    for needle in [
        "RECALL_PROVIDERS",
        "RECALL_PROVIDER_LIMIT",
        "5 providers",
        "50",
        "200",
    ] {
        assert!(line.contains(needle), "names {needle}: {line}");
    }

    // Four providers at 50 is exactly rank's 200: the boot succeeds.
    let four = names[..4].join(",");
    vars.retain(|(k, _)| *k != "RECALL_PROVIDERS");
    vars.push(("RECALL_PROVIDERS", &four));
    let listen = format!("127.0.0.1:{}", free_port());
    vars.retain(|(k, _)| *k != "LISTEN");
    vars.push(("LISTEN", &listen));
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();
    booted.terminate();
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// ADR-0532: no upstream listens, and the boot still succeeds. The health
/// service answers SERVING, and `Recall` is served: the lazy dial's failure
/// moves to the request, which answers UNAVAILABLE naming the provider (R3).
#[tokio::test]
async fn with_no_upstream_listening_the_boot_succeeds_and_recall_answers_unavailable() {
    let listen = format!("127.0.0.1:{}", free_port());
    // Ports taken and released: nothing listens on them for this boot.
    let dead = [free_port(), free_port(), free_port()].map(|p| p.to_string());
    let mut vars = cleartext_env();
    let overrides = [
        ("LISTEN", listen.as_str()),
        ("PROVIDER_MEMORY_PORT", dead[0].as_str()),
        ("RANK_PORT", dead[1].as_str()),
        ("TAG_PORT", dead[2].as_str()),
    ];
    vars.retain(|(k, _)| !overrides.iter().any(|(o, _)| o == k));
    vars.extend(overrides);
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();

    let endpoint = format!("http://{listen}");
    let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = HealthClient::new(channel);
    for service in ["", "yadgar.recall.v1.RecallService"] {
        let status = health
            .check(HealthCheckRequest {
                service: service.to_string(),
            })
            .await
            .unwrap_or_else(|e| panic!("health check for {service:?}: {e:?}"))
            .into_inner()
            .status;
        assert_eq!(status, ServingStatus::Serving as i32, "{service:?}");
    }

    let mut recall = RecallServiceClient::connect(endpoint).await.unwrap();
    let error = recall
        .recall(RecallRequest {
            scope: Some(Scope {
                user_id: "u1".into(),
                project_id: "acme/a".into(),
                ..Default::default()
            }),
            query: "borrow".into(),
            ..Default::default()
        })
        .await
        .expect_err("no provider listens");
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    booted.terminate();
}

/// THE LINE MEANS THE PORT IS BOUND (write#14). "recall listening" used to be
/// logged before the server task was spawned, so a client that connected the
/// moment it read the line could get `ConnectionRefused`. The race is narrow,
/// so one boot proves little: boot repeatedly and connect with NO retry.
#[test]
fn the_listening_line_is_never_logged_before_the_port_accepts_a_connection() {
    for round in 0..25 {
        let listen = format!("127.0.0.1:{}", free_port());
        let mut vars = cleartext_env();
        vars.retain(|(k, _)| *k != "LISTEN");
        vars.push(("LISTEN", &listen));
        let mut booted = Booted::start(&vars);
        booted.wait_until_listening();
        let connected = std::net::TcpStream::connect(&listen);
        booted.terminate();
        connected.unwrap_or_else(|e| {
            panic!("round {round}: the line was logged but {listen} refused: {e}")
        });
    }
}

/// THE EXIT OF A BOOT MUST NOT WAIT ON THE HOST'S DISK (yaadgaar 1549). The
/// overlay the rig mounts over `/etc` is flushed to its upper layer's
/// filesystem when the namespace dies, unless it is `volatile`. On a busy CI
/// runner that flush outlasted `BOOT_DEADLINE` and four refusing boots failed
/// after printing their `Error: ` line. The flush has no deterministic trigger
/// here, so this holds the mount option that removes it.
#[test]
fn the_rigs_overlay_is_volatile_so_its_teardown_does_not_flush_the_host_disk() {
    let table = mountinfo();
    // The host may itself be an overlay (a container runner): take the mount
    // on `/etc`, the fifth field, which is the rig's.
    let line = table
        .lines()
        .rfind(|l| l.split(' ').nth(4) == Some("/etc") && l.contains(" - overlay overlay "))
        .unwrap_or_else(|| panic!("no overlay mount on /etc in:\n{table}"));
    // Older kernels show the flag as `volatile`, newer ones as `fsync=volatile`.
    let super_options = line.rsplit(" - overlay overlay ").next().unwrap();
    assert!(
        super_options
            .split(',')
            .any(|o| o == "volatile" || o == "fsync=volatile"),
        "the overlay must be mounted `volatile`: {super_options}"
    );
}
