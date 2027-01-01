//! R4: the query embedding (plan § R4; ADR-1664). `recall` calls `embed` at
//! most once per query, and only when a provider this request asks is marked
//! `wantsEmbedding`. The vector and its checkpoint digest go only to those
//! providers. When `embed` fails, they get an empty `query_embedding` and fall
//! back to their lexical arm; `embed` is not a provider, so it is never named
//! in `degraded_providers`.
//!
//! The cases run `recall` over a real listener in front of real tonic stubs
//! (`tests/stubs`), and the boot cases run the real binary (`tests/support`).

mod stubs;
mod support;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use stubs::{ask, cand, embedding_env, within, world_embedding, CHECKPOINT, VECTOR};
use support::{cleartext_env, run_to_exit};
use tonic::Code;
use yadgar_recall::pb::yadgar::embed::v1::{EmbedKind, EmbedResponse, Embedding};
use yadgar_recall::pb::yadgar::recall::v1::SearchRequest;
use yadgar_recall::registry::Registry;

const QUERY: &str = "how do we pin a proto";

/// The `Search` one provider stub received (exactly one).
fn only_search(requests: Vec<SearchRequest>, who: &str) -> SearchRequest {
    assert_eq!(requests.len(), 1, "{who} receives exactly one Search");
    requests.into_iter().next().unwrap()
}

fn assert_lexical(search: &SearchRequest, who: &str) {
    assert!(
        search.query_embedding.is_empty(),
        "{who}: empty query_embedding, got {:?}",
        search.query_embedding
    );
    assert!(
        search.query_embedding_checkpoint_sha256.is_empty(),
        "{who}: empty digest, got {:?}",
        search.query_embedding_checkpoint_sha256
    );
}

/// Criterion 1. MUTATION: send the vector to every selected provider, and the
/// `wiki` half is red; embed once per wanting provider, and the count is red.
#[tokio::test]
async fn the_vector_and_its_digest_go_only_to_the_provider_that_wants_them() {
    let mut w = world_embedding([true, false]).await;
    w.memory.returns(vec![cand("urn:m:1", 0.9)]);
    w.client
        .recall(ask(QUERY, 10))
        .await
        .expect("Recall answers OK");

    let embeds = w.embed.probe.requests();
    assert_eq!(embeds.len(), 1, "embed receives exactly one call");
    assert_eq!(embeds[0].kind, EmbedKind::Query as i32, "kind QUERY");
    assert_eq!(embeds[0].texts, vec![QUERY.to_string()], "texts [query]");
    assert!(
        embeds[0].scope.is_some(),
        "the Scope travels (embed refuses none)"
    );

    let memory = only_search(w.memory.probe.requests(), "memory");
    assert_eq!(
        memory.query_embedding,
        VECTOR.to_vec(),
        "memory gets the vector"
    );
    assert_eq!(memory.query_embedding_checkpoint_sha256, CHECKPOINT);
    let wiki = only_search(w.wiki.probe.requests(), "wiki");
    assert_lexical(&wiki, "wiki");
}

/// Two providers that both want a vector still cost one `embed` call.
#[tokio::test]
async fn two_wanting_providers_share_one_embed_call() {
    let mut w = world_embedding([true, true]).await;
    w.memory.returns(vec![cand("urn:m:1", 0.9)]);
    w.client
        .recall(ask(QUERY, 10))
        .await
        .expect("Recall answers OK");

    assert_eq!(w.embed.probe.calls(), 1, "one embed call for both");
    for (stub, who) in [(&w.memory, "memory"), (&w.wiki, "wiki")] {
        let search = only_search(stub.probe.requests(), who);
        assert_eq!(search.query_embedding, VECTOR.to_vec(), "{who}");
        assert_eq!(
            search.query_embedding_checkpoint_sha256, CHECKPOINT,
            "{who}"
        );
    }
}

/// Criterion 2.
#[tokio::test]
async fn no_wanting_provider_means_no_embed_call() {
    let mut w = world_embedding([false, false]).await;
    w.memory.returns(vec![cand("urn:m:1", 0.9)]);
    w.client
        .recall(ask(QUERY, 10))
        .await
        .expect("Recall answers OK");

    assert_eq!(w.embed.probe.calls(), 0, "embed receives no call");
    assert_lexical(&only_search(w.memory.probe.requests(), "memory"), "memory");
    assert_lexical(&only_search(w.wiki.probe.requests(), "wiki"), "wiki");
}

/// Criterion 3. MUTATION: decide on the registry instead of the providers
/// this request selected, and this is red.
#[tokio::test]
async fn a_request_that_asks_no_wanting_provider_makes_no_embed_call() {
    let mut w = world_embedding([true, false]).await;
    w.wiki.returns(vec![cand("urn:w:1", 0.9)]);
    let mut request = ask(QUERY, 10);
    request.providers = vec!["wiki".into()];
    w.client.recall(request).await.expect("Recall answers OK");

    assert_eq!(w.embed.probe.calls(), 0, "no asked provider wants a vector");
    assert_eq!(w.memory.probe.calls(), 0, "memory was not asked");
    assert_lexical(&only_search(w.wiki.probe.requests(), "wiki"), "wiki");
}

/// Criterion 4. MUTATION: add `embed` to `degraded_providers`, or fail the
/// call, and this is red.
#[tokio::test]
async fn an_unavailable_embed_falls_back_to_the_lexical_arm() {
    let mut w = world_embedding([true, false]).await;
    w.embed.fails(Code::Unavailable);
    w.memory.returns(vec![cand("urn:m:1", 0.9)]);
    let answer = w
        .client
        .recall(ask(QUERY, 10))
        .await
        .expect("Recall answers OK")
        .into_inner();

    assert_eq!(w.embed.probe.calls(), 1);
    assert_lexical(&only_search(w.memory.probe.requests(), "memory"), "memory");
    assert!(
        !answer.degraded_providers.iter().any(|p| p == "embed"),
        "embed is not a provider: {:?}",
        answer.degraded_providers
    );
    assert!(
        answer.degraded_providers.is_empty(),
        "{:?}",
        answer.degraded_providers
    );
}

/// An answer `recall` cannot use is an `embed` failure too (decided under
/// ADR-1804): not exactly one embedding, an empty vector, or no checkpoint.
#[tokio::test]
async fn a_malformed_embed_answer_falls_back_to_the_lexical_arm() {
    let good = Embedding {
        values: VECTOR.to_vec(),
        truncated: false,
    };
    let malformed = [
        ("no embedding", vec![], CHECKPOINT),
        (
            "two embeddings",
            vec![good.clone(), good.clone()],
            CHECKPOINT,
        ),
        (
            "an empty vector",
            vec![Embedding {
                values: vec![],
                truncated: false,
            }],
            CHECKPOINT,
        ),
        ("no checkpoint", vec![good.clone()], ""),
    ];
    for (what, embeddings, checkpoint) in malformed {
        let mut w = world_embedding([true, false]).await;
        w.embed.answers(EmbedResponse {
            embeddings,
            model: "stub/model".into(),
            checkpoint_sha256: checkpoint.into(),
            dimensions: 3,
        });
        w.memory.returns(vec![cand("urn:m:1", 0.9)]);
        let answer = w
            .client
            .recall(ask(QUERY, 10))
            .await
            .unwrap_or_else(|s| panic!("{what}: Recall answers OK, got {s:?}"))
            .into_inner();
        assert_lexical(&only_search(w.memory.probe.requests(), "memory"), what);
        assert!(answer.degraded_providers.is_empty(), "{what}");
    }
}

/// Criterion 5. `embed` never takes the whole deadline: the providers are
/// called with an empty `query_embedding` before 2 s pass, and with time
/// still left to answer in. MUTATION: bound the embed call by the fan-out's
/// whole remaining time, and `memory` is never called (red).
#[tokio::test]
async fn a_slow_embed_does_not_starve_the_providers() {
    let mut w = world_embedding([true, false]).await;
    w.embed.delay(Duration::from_secs(5));
    w.memory.returns(vec![cand("urn:m:1", 0.9)]);
    let started = Instant::now();
    let answer = w
        .client
        .recall(within(ask(QUERY, 10), Duration::from_secs(2)))
        .await
        .expect("Recall answers OK")
        .into_inner();
    let elapsed = started.elapsed();

    assert!(elapsed < Duration::from_secs(2), "answered in {elapsed:?}");
    let memory = only_search(w.memory.probe.requests(), "memory");
    assert_lexical(&memory, "memory");
    let left = w.memory.probe.deadlines()[0].expect("memory's Search carries a deadline");
    assert!(
        left >= Duration::from_millis(500),
        "memory is called with usable time left, got {left:?}"
    );
    assert_eq!(answer.hits.len(), 1, "memory's candidate is answered");
}

// ── THE REGISTRY AND THE BOOT ────────────────────────────────────────────────

const EMBED_KEYS: [&str; 4] = [
    "EMBED_HOST",
    "EMBED_PORT",
    "EMBED_REQUEST_TIMEOUT_SECONDS",
    "EMBED_TLS_ENABLED",
];

fn registry(env: &HashMap<String, String>) -> Result<Registry, String> {
    Registry::from_lookup(|k| env.get(k).cloned())
}

/// Criterion 6, at the function `main` calls.
#[test]
fn each_embed_variable_unset_while_a_provider_wants_one_refuses_naming_it() {
    for key in EMBED_KEYS {
        let mut env = embedding_env([1, 2, 3, 4], [true, false], 5);
        env.remove(key);
        let refusal = registry(&env).expect_err(key);
        assert!(refusal.contains(key), "{key} unset: {refusal}");
    }
}

/// With no provider wanting a vector, `EMBED_*` is not read at all, and
/// `embed` is not dialled or watched.
#[test]
fn no_wanting_provider_reads_no_embed_variable() {
    let mut env = embedding_env([1, 2, 3, 4], [false, false], 5);
    for key in EMBED_KEYS {
        env.remove(key);
    }
    let registry = registry(&env).expect("no embed variable is needed");
    assert!(registry.embed.is_none());
    assert!(registry.providers.iter().all(|p| !p.wants_embedding));
}

#[test]
fn wants_embedding_is_required_and_is_zero_or_one() {
    let mut env = embedding_env([1, 2, 3, 4], [true, false], 5);
    env.remove("PROVIDER_WIKI_WANTS_EMBEDDING");
    let refusal = registry(&env).expect_err("absent");
    assert!(
        refusal.contains("PROVIDER_WIKI_WANTS_EMBEDDING"),
        "{refusal}"
    );
    for bad in ["", "true", "2", "yes"] {
        let mut env = embedding_env([1, 2, 3, 4], [true, false], 5);
        env.insert("PROVIDER_WIKI_WANTS_EMBEDDING".into(), bad.into());
        let refusal = registry(&env).expect_err(bad);
        assert!(
            refusal.contains("PROVIDER_WIKI_WANTS_EMBEDDING"),
            "{bad:?}: {refusal}"
        );
    }
    let env = embedding_env([1, 2, 3, 4], [true, false], 5);
    let registry = registry(&env).expect("valid");
    let wants: Vec<bool> = registry
        .providers
        .iter()
        .map(|p| p.wants_embedding)
        .collect();
    assert_eq!(wants, [true, false]);
    let embed = registry
        .embed
        .expect("embed is read when a provider wants it");
    assert_eq!(embed.prefix, "EMBED");
    assert_eq!(embed.port, 5);
    assert_eq!(embed.request_timeout, Duration::from_secs(15));
}

/// Criterion 6, through the real binary: the refusal reaches the operator.
#[test]
fn the_binary_refuses_to_boot_naming_each_missing_embed_variable() {
    for key in EMBED_KEYS {
        let mut vars = cleartext_env();
        vars.retain(|(k, _)| *k != "PROVIDER_MEMORY_WANTS_EMBEDDING");
        vars.push(("PROVIDER_MEMORY_WANTS_EMBEDDING", "1"));
        vars.extend([
            ("EMBED_HOST", "127.0.0.1"),
            ("EMBED_PORT", "50052"),
            ("EMBED_REQUEST_TIMEOUT_SECONDS", "15"),
            ("EMBED_TLS_ENABLED", "0"),
        ]);
        vars.retain(|(k, _)| *k != key);
        let (status, output) = run_to_exit(&vars);
        assert!(!status.success(), "{key} unset: the boot must refuse");
        let line = output
            .lines()
            .rfind(|l| l.starts_with("Error: "))
            .unwrap_or_else(|| panic!("{key}: no `Error: ` line in {output}"));
        assert!(line.contains(key), "{key} unset: {line}");
    }
}
