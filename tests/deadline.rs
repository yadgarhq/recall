//! `Recall` (R3) under the caller's one deadline (ADR-1019) with the rank
//! reserve (ADR-1663). Each case asserts that the call it cut off actually
//! STOPPED (the stub's handler was dropped and never finished), not only the
//! status `recall` answered.

mod stubs;

use std::time::{Duration, Instant};

use tonic::Code;

use stubs::{ask, cand, settle, urns, within, world};

const RESERVE_MS: u64 = 500;
const SLOW: Duration = Duration::from_secs(5);

/// A slow provider is cut at `remaining − reserve`, named, and the rest is
/// reranked within the caller's 2 s.
#[tokio::test]
async fn a_slow_provider_is_cut_before_the_rank_reserve() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.0), cand("m2", 0.0)]);
    w.rank.scores(&[("m2", 2.0), ("m1", 1.0)]);
    w.wiki.delay(SLOW);
    let started = Instant::now();
    let answer = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(2)))
        .await
        .unwrap()
        .into_inner();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    let wiki_deadline = w.wiki.probe.deadlines()[0].expect("wiki's Search carries a deadline");
    assert!(
        wiki_deadline <= Duration::from_millis(1_500),
        "{wiki_deadline:?}"
    );
    assert_eq!(answer.degraded_providers, ["wiki"]);
    assert_eq!(urns(&answer.hits), ["m2", "m1"]);
    assert!(answer.reranked);
    settle().await;
    assert_eq!(w.wiki.probe.cancelled(), 1, "wiki's Search was cancelled");
    assert_eq!(w.wiki.probe.completed(), 0, "wiki's Search never finished");
}

/// A slow rank is cut inside the caller's deadline; the answer is the degraded
/// order, and rank's call is cancelled.
#[tokio::test]
async fn a_slow_rank_is_cut_and_the_degraded_order_returns() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9)]);
    w.wiki.returns(vec![cand("w1", 7.0)]);
    w.rank.delay(SLOW);
    let started = Instant::now();
    let answer = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(2)))
        .await
        .unwrap()
        .into_inner();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert!(!answer.reranked);
    assert_eq!(urns(&answer.hits), ["m1", "w1"]);
    assert!(answer.hits.iter().all(|h| h.score == 0.0));
    settle().await;
    assert_eq!(w.rank.probe.calls(), 1);
    assert_eq!(w.rank.probe.cancelled(), 1, "rank's call was cancelled");
    assert_eq!(w.rank.probe.completed(), 0);
}

/// Both providers slow: every call ended at recall's own bound, so the answer
/// is DEADLINE_EXCEEDED within 1.2 s, naming both, and both were cancelled.
#[tokio::test]
async fn every_provider_cut_at_recalls_bound_is_deadline_exceeded() {
    let mut w = world(RESERVE_MS).await;
    w.memory.delay(SLOW);
    w.wiki.delay(SLOW);
    let started = Instant::now();
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_millis(1_200),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
    settle().await;
    for stub in [&w.memory, &w.wiki] {
        assert_eq!(stub.probe.cancelled(), 1, "{}", stub.name);
        assert_eq!(stub.probe.completed(), 0, "{}", stub.name);
    }
    assert_eq!(w.rank.probe.calls(), 0);
}

/// Less time than the reserve: the fan-out takes what is left, rank is skipped,
/// and the answer is OK with `reranked = false` (step 3).
#[tokio::test]
async fn less_time_than_the_reserve_skips_rank() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9)]);
    w.wiki.returns(vec![cand("w1", 7.0)]);
    let answer = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_millis(400)))
        .await
        .unwrap()
        .into_inner();
    for stub in [&w.memory, &w.wiki] {
        let deadline = stub.probe.deadlines()[0].expect("each Search carries a deadline");
        assert!(
            deadline <= Duration::from_millis(350),
            "{}: {deadline:?}",
            stub.name
        );
    }
    assert_eq!(w.rank.probe.calls(), 0);
    assert!(!answer.reranked);
    assert_eq!(urns(&answer.hits), ["m1", "w1"]);
}

/// A call with no deadline is still bounded: each inner call carries its
/// ceiling (#1392).
#[tokio::test]
async fn a_call_with_no_deadline_bounds_each_inner_call_by_its_ceiling() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9)]);
    w.client.recall(ask("borrow", 10)).await.unwrap();
    for stub in [&w.memory, &w.wiki] {
        let deadline = stub.probe.deadlines()[0].expect("the ceiling is stamped");
        assert!(
            deadline <= Duration::from_secs(15),
            "{}: {deadline:?}",
            stub.name
        );
    }
    let rank = w.rank.probe.deadlines()[0].expect("rank's ceiling is stamped");
    assert!(rank <= Duration::from_secs(15), "{rank:?}");
}
