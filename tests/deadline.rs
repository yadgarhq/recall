//! `Recall` (R3) under the caller's one deadline (ADR-1019) with the rank
//! reserve (ADR-1663). Each case asserts that the call it cut off actually
//! STOPPED (the stub's handler was dropped and never finished), not only the
//! status `recall` answered.

mod stubs;

use std::time::{Duration, Instant};

use tonic::Code;

use stubs::{ask, cand, settle, urns, within, world, world_with, CEILINGS};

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
    // 2 s − ANSWER_RESERVE (50 ms) − reserve (500 ms) − dial's margin (50 ms)
    // = 1.4 s. The upper bound fails if either 50 ms is dropped; the lower one
    // fails if the reserve is taken twice.
    assert!(
        wiki_deadline <= Duration::from_millis(1_420),
        "{wiki_deadline:?}"
    );
    assert!(
        wiki_deadline >= Duration::from_millis(1_200),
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
        // 400 ms − ANSWER_RESERVE (50 ms) − dial's margin (50 ms) = 300 ms.
        assert!(
            deadline <= Duration::from_millis(320),
            "{}: {deadline:?}",
            stub.name
        );
        assert!(
            deadline >= Duration::from_millis(200),
            "{}: {deadline:?}",
            stub.name
        );
    }
    assert_eq!(w.rank.probe.calls(), 0);
    assert!(!answer.reranked);
    assert_eq!(urns(&answer.hits), ["m1", "w1"]);
}

/// A call with no deadline is still bounded: each inner call, the two tag
/// calls included, carries ITS OWN ceiling (#1392). The ceilings differ, so a
/// call stamped with another upstream's ceiling is caught.
#[tokio::test]
async fn a_call_with_no_deadline_bounds_each_inner_call_by_its_ceiling() {
    // memory, wiki, rank, tag.
    let ceilings = [14, 15, 16, 17];
    let mut w = world_with(RESERVE_MS, ceilings, None).await;
    w.tag.expands(&[("rust", &["id:rust"])]);
    let mut m1 = cand("m1", 0.9);
    m1.tags = vec!["id:rust".into()];
    w.memory.returns(vec![m1]);
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into()];
    let answer = w.client.recall(req).await.unwrap().into_inner();
    assert_eq!(answer.tag_rows.len(), 1, "BatchGetTags ran");
    let within_ceiling = |what: &str, deadline: Option<Duration>, ceiling: u64| {
        let deadline = deadline.unwrap_or_else(|| panic!("{what}: the ceiling is stamped"));
        let ceiling = Duration::from_secs(ceiling);
        assert!(deadline <= ceiling, "{what}: {deadline:?}");
        assert!(
            deadline > ceiling - Duration::from_secs(1),
            "{what}: {deadline:?} is not its own ceiling {ceiling:?}"
        );
    };
    within_ceiling("memory", w.memory.probe.deadlines()[0], ceilings[0]);
    within_ceiling("wiki", w.wiki.probe.deadlines()[0], ceilings[1]);
    within_ceiling("rank", w.rank.probe.deadlines()[0], ceilings[2]);
    within_ceiling("ExpandTags", w.tag.expand.deadlines()[0], ceilings[3]);
    within_ceiling("BatchGetTags", w.tag.batch.deadlines()[0], ceilings[3]);
}

/// `ExpandTags` cut at recall's own bound answers DEADLINE_EXCEEDED, not
/// UNAVAILABLE (#1398, decided under ADR-1804, option (b)), calls no provider
/// and no rank, and the cut call stopped.
#[tokio::test]
async fn an_expand_cut_at_recalls_bound_is_deadline_exceeded() {
    let mut w = world(RESERVE_MS).await;
    w.tag.expands(&[("rust", &["id:rust"])]);
    w.tag.expand_delay(SLOW);
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into()];
    let started = Instant::now();
    let error = w
        .client
        .recall(within(req, Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_millis(1_200),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error:?}");
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    assert_eq!(w.rank.probe.calls(), 0);
    settle().await;
    assert_eq!(w.tag.expand.cancelled(), 1, "ExpandTags was cancelled");
    assert_eq!(w.tag.expand.completed(), 0);
}

/// A provider whose TCP connect never completes is cut by recall ITSELF at
/// its bound (`fanout::bounded`): tonic's own request timer does not run while
/// the channel waits to connect, so without the local cut the whole handler
/// would run into its deadline and answer DEADLINE_EXCEEDED.
///
/// `192.0.2.1` is TEST-NET-1 (RFC 5737), never routed: on a host that drops
/// the SYN the connect hangs, which is the case this holds. A host that
/// answers "unreachable" at once fails the call fast instead; the expected
/// answer is the same either way, so the case cannot flake, it only stops
/// discriminating there. A loopback listener that accepts and never speaks
/// does NOT hold it: tonic's timer already runs once the TCP connect is done
/// (measured with the local cut removed).
#[tokio::test]
async fn a_provider_whose_connect_hangs_is_cut_at_the_bound() {
    let mut w = world_with(RESERVE_MS, CEILINGS, Some(("192.0.2.1", 50051))).await;
    w.memory.returns(vec![cand("m1", 0.9)]);
    let started = Instant::now();
    let answer = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap()
        .into_inner();
    assert!(
        started.elapsed() < Duration::from_millis(1_200),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(answer.degraded_providers, ["wiki"]);
    assert_eq!(urns(&answer.hits), ["m1"]);
}

/// Every provider answered OK, partial and empty, `DEADLINE_MARGIN` before the
/// deadline it was sent: how memory and graph answer when the deadline cuts
/// their own inner call (dial's margin, F13). Those calls ended because
/// recall's bound passed, so the answer is DEADLINE_EXCEEDED (step 7, #1547),
/// naming both, and rank is not called.
#[tokio::test]
async fn every_provider_partial_and_empty_at_the_margin_is_deadline_exceeded() {
    let mut w = world(RESERVE_MS).await;
    for stub in [&w.memory, &w.wiki] {
        stub.returns_partial(vec![]);
        stub.answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    }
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
    for stub in [&w.memory, &w.wiki] {
        assert_eq!(stub.probe.completed(), 1, "{} answered", stub.name);
    }
    assert_eq!(w.rank.probe.calls(), 0);
}

/// The same one hop further down: a provider whose own upstream was cut at ITS
/// margin answers two margins before recall's bound. That is still the
/// deadline, not an outage.
#[tokio::test]
async fn a_cut_two_margins_before_the_bound_is_still_the_deadline() {
    let mut w = world(RESERVE_MS).await;
    for stub in [&w.memory, &w.wiki] {
        stub.returns_partial(vec![]);
        stub.answers_before_deadline(2 * yadgar_dial::DEADLINE_MARGIN);
    }
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error:?}");
}

/// A partial, empty answer well inside the bound is a degraded provider, not a
/// deadline cut: with one such provider beside a cut one, the answer stays
/// UNAVAILABLE (step 7: DEADLINE_EXCEEDED only when EVERY call ended at the
/// bound).
#[tokio::test]
async fn an_early_partial_answer_is_not_a_deadline_cut() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns_partial(vec![]);
    w.memory
        .answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    w.wiki.returns_partial(vec![]);
    // The bound is about 400 ms; wiki answers about 100 ms into it.
    w.wiki.answers_before_deadline(Duration::from_millis(300));
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
}

/// One real result beside a provider cut at the margin: the answer is OK with
/// the result, and the cut provider is named in `degraded_providers`.
#[tokio::test]
async fn one_result_beside_a_cut_provider_is_ok_and_partial() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9)]);
    w.wiki.returns_partial(vec![]);
    w.wiki.answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    let answer = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.degraded_providers, ["wiki"]);
    assert_eq!(urns(&answer.hits), ["m1"]);
}

/// Every provider answered status DEADLINE_EXCEEDED `DEADLINE_MARGIN` before
/// the deadline it was sent: how a provider answers when the caller's own
/// deadline cuts it (ADR-1919 (2)). Those calls ended because recall's bound
/// passed, so the answer is DEADLINE_EXCEEDED (step 7, #1547 option (b)),
/// naming both, and rank is not called.
#[tokio::test]
async fn every_provider_deadline_exceeded_at_the_margin_is_deadline_exceeded() {
    let mut w = world(RESERVE_MS).await;
    for stub in [&w.memory, &w.wiki] {
        stub.fails(Code::DeadlineExceeded);
        stub.answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    }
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
    for stub in [&w.memory, &w.wiki] {
        assert_eq!(stub.probe.completed(), 1, "{} answered", stub.name);
    }
    assert_eq!(w.rank.probe.calls(), 0);
}

/// The same one hop further down: a provider that passes through its own
/// upstream's DEADLINE_EXCEEDED answers two margins before recall's bound.
#[tokio::test]
async fn a_deadline_exceeded_two_margins_before_the_bound_is_still_the_deadline() {
    let mut w = world(RESERVE_MS).await;
    for stub in [&w.memory, &w.wiki] {
        stub.fails(Code::DeadlineExceeded);
        stub.answers_before_deadline(2 * yadgar_dial::DEADLINE_MARGIN);
    }
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error:?}");
}

/// A new provider that passes the cut through as DEADLINE_EXCEEDED beside an
/// old provider that answers partial and empty at the bound (recall v0.3.1's
/// rule): both ended at the bound, so the answer is DEADLINE_EXCEEDED.
#[tokio::test]
async fn a_deadline_exceeded_beside_an_empty_partial_at_the_bound_is_the_deadline() {
    let mut w = world(RESERVE_MS).await;
    w.memory.fails(Code::DeadlineExceeded);
    w.memory
        .answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    w.wiki.returns_partial(vec![]);
    w.wiki.answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error:?}");
}

/// A DEADLINE_EXCEEDED well inside the bound did not end at recall's bound:
/// with one such provider beside one cut at the margin, the answer stays
/// UNAVAILABLE.
#[tokio::test]
async fn an_early_deadline_exceeded_is_not_a_deadline_cut() {
    let mut w = world(RESERVE_MS).await;
    w.memory.fails(Code::DeadlineExceeded);
    w.memory
        .answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    w.wiki.fails(Code::DeadlineExceeded);
    // The bound is about 400 ms; wiki answers about 100 ms into it.
    w.wiki.answers_before_deadline(Duration::from_millis(300));
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(error.message().contains("memory"), "{error:?}");
    assert!(error.message().contains("wiki"), "{error:?}");
}

/// Another status at the bound is a failure, not a cut: UNAVAILABLE stays.
#[tokio::test]
async fn another_status_at_the_bound_is_not_a_deadline_cut() {
    let mut w = world(RESERVE_MS).await;
    for stub in [&w.memory, &w.wiki] {
        stub.fails(Code::Unavailable);
        stub.answers_before_deadline(yadgar_dial::DEADLINE_MARGIN);
    }
    let error = w
        .client
        .recall(within(ask("borrow", 10), Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
}
