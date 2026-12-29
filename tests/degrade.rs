//! `Recall` (R3) degrading loudly: a provider down or partial, every provider
//! down, rank down (ADR-1662), and the tag names failing open (ADR-1799).

mod stubs;

use std::net::TcpListener;

use tonic::Code;

use stubs::{ask, cand, recall_client, registry, urns, world, CEILINGS};
use yadgar_recall::upstream::connect_all;

const RESERVE_MS: u64 = 500;

/// `BatchGetTags` failing leaves the answer OK, with the ids, no rows and the
/// warning `TAG_NAMES_UNAVAILABLE: UNAVAILABLE`.
#[tokio::test]
async fn tag_names_fail_open() {
    let mut w = world(RESERVE_MS).await;
    let mut m1 = cand("m1", 0.0);
    m1.tags = vec!["id:a".into()];
    w.memory.returns(vec![m1]);
    w.tag.batch_fails(Code::Unavailable);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["m1"]);
    assert_eq!(answer.hits[0].tags, ["id:a"]);
    assert!(answer.tag_rows.is_empty());
    assert_eq!(answer.warnings, ["TAG_NAMES_UNAVAILABLE: UNAVAILABLE"]);
    assert_eq!(w.tag.batch.calls(), 1);
}

/// One provider down: the other's hits, and the down one is named.
#[tokio::test]
async fn one_provider_down_is_named_in_degraded_providers() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.0)]);
    w.wiki.fails(Code::Unavailable);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["m1"]);
    assert_eq!(answer.degraded_providers, ["wiki"]);
    assert!(answer.reranked);
}

/// A partial answer is ranked AND named.
#[tokio::test]
async fn a_partial_answer_is_ranked_and_named() {
    let mut w = world(RESERVE_MS).await;
    w.wiki.returns_partial(vec![cand("w1", 0.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["w1"]);
    let ranked = &w.rank.probe.requests()[0].documents;
    assert_eq!(ranked[0].id, "w1");
    assert_eq!(answer.degraded_providers, ["wiki"]);
}

/// Every provider down is UNAVAILABLE, naming each.
#[tokio::test]
async fn every_provider_down_is_unavailable_naming_them() {
    let mut w = world(RESERVE_MS).await;
    w.memory.fails(Code::Unavailable);
    w.wiki.fails(Code::Unavailable);
    let error = w.client.recall(ask("borrow", 10)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
}

/// A provider answering DEADLINE_EXCEEDED by itself, early, did not end at
/// recall's own bound: every provider down that way is still UNAVAILABLE.
#[tokio::test]
async fn a_providers_own_deadline_exceeded_is_not_recalls_bound() {
    let mut w = world(RESERVE_MS).await;
    w.memory.fails(Code::DeadlineExceeded);
    w.wiki.fails(Code::DeadlineExceeded);
    let error = w.client.recall(ask("borrow", 10)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
}

/// Every provider partial with nothing in it is UNAVAILABLE (step 7), and rank
/// is not called: an OK with nothing would read as "nothing matched".
#[tokio::test]
async fn every_provider_partial_and_empty_is_unavailable() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns_partial(vec![]);
    w.wiki.returns_partial(vec![]);
    let error = w.client.recall(ask("borrow", 10)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
    assert_eq!(w.rank.probe.calls(), 0);
}

/// Nothing listening on any upstream: the lazy dials' failure moves to the
/// request (ADR-0532), and `Recall` answers UNAVAILABLE naming both providers.
#[tokio::test]
async fn upstreams_where_nothing_listens_are_unavailable_at_the_request() {
    let dead = || {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let upstreams = connect_all(&registry(
        [dead(), dead(), dead(), dead()],
        CEILINGS,
        RESERVE_MS,
    ))
    .await
    .unwrap();
    let mut client = recall_client(upstreams).await;
    let error = client.recall(ask("borrow", 10)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
}

/// Both providers OK and empty: OK, no hits, nothing degraded, no rank call.
#[tokio::test]
async fn both_providers_empty_is_ok_with_no_hits() {
    let mut w = world(RESERVE_MS).await;
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert!(answer.hits.is_empty());
    assert!(answer.degraded_providers.is_empty());
    assert_eq!(w.rank.probe.calls(), 0);
}

/// Rank down never fails the call: each provider's list in its own score
/// order, interleaved in registration order, scores 0, `reranked = false`
/// (ADR-1662; O-R4 (a)).
#[tokio::test]
async fn rank_down_interleaves_the_provider_lists() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m2", 0.5), cand("m1", 0.9)]);
    w.wiki.returns(vec![cand("w2", 3.0), cand("w1", 7.0)]);
    w.rank.fails(Code::Unavailable);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["m1", "w1", "m2", "w2"]);
    assert!(answer.hits.iter().all(|h| h.score == 0.0));
    assert!(!answer.reranked);
    assert!(answer.degraded_providers.is_empty());
    assert_eq!(w.rank.probe.calls(), 1);
}

/// The degraded order takes `limit` too.
#[tokio::test]
async fn rank_down_still_takes_the_limit() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9), cand("m2", 0.5)]);
    w.wiki.returns(vec![cand("w1", 7.0)]);
    w.rank.fails(Code::Internal);
    let answer = w
        .client
        .recall(ask("borrow", 2))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["m1", "w1"]);
}

/// tag answering DEADLINE_EXCEEDED by itself, early, is a tag outage:
/// UNAVAILABLE, not recall's own bound (#1398).
#[tokio::test]
async fn tags_own_deadline_exceeded_on_expand_is_unavailable() {
    let mut w = world(RESERVE_MS).await;
    w.tag
        .expand_fails(Code::DeadlineExceeded, "tag stub: tag-db took too long");
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into()];
    let error = w.client.recall(req).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(
        error.message().contains("tag-db took too long"),
        "{error:?}"
    );
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
}

/// An `ExpandTags` answer with fewer expansions than distinct names would drop
/// a filter: fail closed, UNAVAILABLE, no provider called (ADR-1800). Names
/// that tag normalises to one ("Rust", " rust") count once, so they are not
/// refused.
#[tokio::test]
async fn an_expansion_missing_a_name_fails_closed() {
    let mut w = world(RESERVE_MS).await;
    w.tag.expands_raw(&[("rust", &["id:rust"])]);
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into(), "decision".into()];
    let error = w.client.recall(req.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);

    req.require_tags = vec!["Rust".into(), " rust".into()];
    w.client.recall(req).await.unwrap();
    assert_eq!(
        w.memory.probe.calls(),
        1,
        "one normalised name, one expansion"
    );
}
