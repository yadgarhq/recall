//! `Recall` (R3): the fan-out, the merge, the rerank and the tag hop
//! (ADR-1799), against in-process stubs (`tests/stubs`). Plan § R3.

mod stubs;

use std::io;
use std::sync::{Arc, Mutex};

use tonic::{Code, Request};

use stubs::{ask, cand, s1, tag_row, urns, world};
use yadgar_recall::pb::yadgar::recall::v1::recall_service_server::RecallService;
use yadgar_recall::pb::yadgar::recall::v1::RecallRequest;
use yadgar_recall::pb::yadgar::tag::v1::TagIdSet;

/// A reserve far below any case's time, so the rank hop always runs.
const RESERVE_MS: u64 = 500;

/// The fan-out sends each provider scope `S1` unchanged, the query, the
/// per-provider cap, an empty embedding, no tag sets and the request's
/// `exclude_urns`; with no `require_tags`, `tag` gets no `ExpandTags`.
#[tokio::test]
async fn each_provider_receives_the_scope_query_cap_and_excludes() {
    let mut w = world(RESERVE_MS).await;
    let mut req = ask("borrow", 10);
    req.exclude_urns = vec!["x1".into(), "x2".into()];
    w.client.recall(req).await.unwrap();
    for stub in [&w.memory, &w.wiki] {
        let seen = stub.probe.requests();
        assert_eq!(seen.len(), 1, "{}", stub.name);
        let search = &seen[0];
        assert_eq!(search.scope, Some(s1()), "{}", stub.name);
        assert_eq!(search.query_text, "borrow");
        assert_eq!(search.limit, 50, "RECALL_PROVIDER_LIMIT");
        assert!(search.query_embedding.is_empty());
        assert!(search.query_embedding_checkpoint_sha256.is_empty());
        assert!(search.require_tag_sets.is_empty());
        assert_eq!(search.exclude_urns, vec!["x1", "x2"]);
    }
    assert_eq!(w.tag.expand.calls(), 0);
}

/// Hits are ordered by rank's score, carry it, and `reranked` is true.
#[tokio::test]
async fn hits_follow_ranks_scores() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.9), cand("m2", 0.5)]);
    w.wiki.returns(vec![cand("w1", 7.0)]);
    w.rank.scores(&[("w1", 3.0), ("m2", 2.0), ("m1", 1.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(urns(&answer.hits), ["w1", "m2", "m1"]);
    let scores: Vec<f64> = answer.hits.iter().map(|h| h.score).collect();
    assert_eq!(scores, [3.0, 2.0, 1.0]);
    assert!(answer.reranked);
    assert!(answer.degraded_providers.is_empty());
    let providers: Vec<&str> = answer.hits.iter().map(|h| h.provider.as_str()).collect();
    assert_eq!(providers, ["wiki", "memory", "memory"]);
}

/// A URN both providers return reaches rank once and is `memory`'s.
#[tokio::test]
async fn a_urn_from_both_providers_is_one_candidate_and_the_first_registered_wins() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("u", 0.1)]);
    w.wiki.returns(vec![cand("u", 9.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    let sent = &w.rank.probe.requests()[0].documents;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].id, "u");
    assert_eq!(answer.hits.len(), 1);
    assert_eq!(answer.hits[0].provider, "memory");
}

/// `limit` takes the top of the reranked list: 0 means 10, above 50 means 50.
#[tokio::test]
async fn limit_bounds_the_hits() {
    let mut w = world(RESERVE_MS).await;
    let many = |n: usize, p: &str| -> Vec<_> {
        (0..n).map(|i| cand(&format!("{p}{i:02}"), 0.0)).collect()
    };
    w.memory.returns(many(6, "m"));
    w.wiki.returns(many(6, "w"));
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.hits.len(), 10);

    w.memory.returns(many(50, "m"));
    w.wiki.returns(many(50, "w"));
    let answer = w
        .client
        .recall(ask("borrow", 0))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.hits.len(), 10, "limit 0 means 10");
    let answer = w
        .client
        .recall(ask("borrow", 1000))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.hits.len(), 50, "limit 1000 means 50");
}

/// A hit keeps its tag ids; `tag` gets ONE `BatchGetTags` with the distinct ids
/// of all hits, and its rows are `tag_rows` (ADR-1799).
#[tokio::test]
async fn hits_carry_tag_ids_and_one_batch_get_names_them() {
    let mut w = world(RESERVE_MS).await;
    let mut m1 = cand("m1", 0.0);
    m1.tags = vec!["id:a".into(), "id:b".into()];
    let mut w1 = cand("w1", 0.0);
    w1.tags = vec!["id:b".into(), "id:c".into()];
    w.memory.returns(vec![m1]);
    w.wiki.returns(vec![w1]);
    w.rank.scores(&[("m1", 2.0), ("w1", 1.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.hits[0].tags, ["id:a", "id:b"]);
    assert_eq!(answer.hits[1].tags, ["id:b", "id:c"]);
    let batches = w.tag.batch.requests();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].ids, ["id:a", "id:b", "id:c"]);
    assert_eq!(batches[0].scope, Some(s1()));
    assert_eq!(
        answer.tag_rows,
        ["id:a", "id:b", "id:c"].map(tag_row).to_vec()
    );
    assert!(answer.warnings.is_empty(), "{:?}", answer.warnings);
}

/// Hits with no tags make no `BatchGetTags`.
#[tokio::test]
async fn hits_without_tags_make_no_batch_get() {
    let mut w = world(RESERVE_MS).await;
    w.memory.returns(vec![cand("m1", 0.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.hits.len(), 1);
    assert_eq!(w.tag.batch.calls(), 0);
}

/// `require_tags` are expanded ONCE, and every provider gets the sets and no
/// names (ADR-1799).
#[tokio::test]
async fn require_tags_are_expanded_once_and_sent_as_sets() {
    let mut w = world(RESERVE_MS).await;
    w.tag.expands(&[
        ("Decision", &["id:decision", "id:decisions"]),
        ("rust", &["id:rust"]),
    ]);
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["Decision".into(), "rust".into()];
    w.client.recall(req).await.unwrap();
    let expands = w.tag.expand.requests();
    assert_eq!(expands.len(), 1);
    assert_eq!(expands[0].tags, ["Decision", "rust"]);
    assert_eq!(expands[0].scope, Some(s1()));
    let sets = vec![
        TagIdSet {
            ids: vec!["id:decision".into(), "id:decisions".into()],
        },
        TagIdSet {
            ids: vec!["id:rust".into()],
        },
    ];
    for stub in [&w.memory, &w.wiki] {
        let seen = stub.probe.requests();
        assert_eq!(seen.len(), 1, "{}", stub.name);
        assert_eq!(seen[0].require_tag_sets, sets, "{}", stub.name);
        #[allow(deprecated)]
        let names = &seen[0].require_tags;
        assert!(names.is_empty(), "{}: names are never forwarded", stub.name);
    }
}

/// A name `tag` does not know matches nothing: OK, no hits, no provider and no
/// rank call.
#[tokio::test]
async fn an_unknown_tag_answers_ok_with_no_hits_and_calls_nothing() {
    let mut w = world(RESERVE_MS).await;
    w.tag.expands(&[]);
    w.memory.returns(vec![cand("m1", 0.0)]);
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["nope".into()];
    let answer = w.client.recall(req).await.unwrap().into_inner();
    assert!(answer.hits.is_empty());
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    assert_eq!(w.rank.probe.calls(), 0);
}

/// A tag outage on `ExpandTags` is UNAVAILABLE: a dropped filter would return
/// records the caller did not ask for.
#[tokio::test]
async fn an_expand_outage_is_unavailable_and_calls_no_provider() {
    let mut w = world(RESERVE_MS).await;
    w.tag.expand_fails(Code::Unavailable, "tag stub is down");
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into()];
    let error = w.client.recall(req).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
}

/// `INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` from `ExpandTags` pass through
/// with the stub's own message (D-R1a).
#[tokio::test]
async fn expand_refusals_pass_through_with_their_message() {
    for code in [Code::InvalidArgument, Code::ResourceExhausted] {
        let mut w = world(RESERVE_MS).await;
        let message = format!("tag stub: {code:?} for rust");
        w.tag.expand_fails(code, &message);
        let mut req = ask("borrow", 10);
        req.require_tags = vec!["rust".into()];
        let error = w.client.recall(req).await.unwrap_err();
        assert_eq!(error.code(), code, "{error:?}");
        assert_eq!(error.message(), message);
        assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    }
}

/// 501 `exclude_urns` are refused before any call; 500 reach every provider.
#[tokio::test]
async fn exclude_urns_are_bounded_at_500() {
    let mut w = world(RESERVE_MS).await;
    let mut req = ask("borrow", 10);
    req.require_tags = vec!["rust".into()];
    req.exclude_urns = (0..501).map(|i| format!("x{i}")).collect();
    let error = w.client.recall(req.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
    assert!(error.message().contains("500"), "{error:?}");
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    assert_eq!(w.rank.probe.calls() + w.tag.expand.calls(), 0);

    req.require_tags.clear();
    req.exclude_urns.pop();
    w.client.recall(req).await.unwrap();
    for stub in [&w.memory, &w.wiki] {
        assert_eq!(stub.probe.requests()[0].exclude_urns.len(), 500);
    }
}

/// A snippet over 1,024 bytes is cut to its longest UTF-8 prefix of at most
/// 1,024 bytes before rank sees it (ADR-1665; O-R5 (a)).
#[tokio::test]
async fn a_long_snippet_is_cut_on_a_character_boundary() {
    let mut w = world(RESERVE_MS).await;
    let mut long = cand("m1", 0.0);
    long.snippet = "€".repeat(700);
    assert_eq!(long.snippet.len(), 2_100);
    w.memory.returns(vec![long]);
    w.wiki.returns(vec![cand("w1", 0.0)]);
    let answer = w
        .client
        .recall(ask("borrow", 10))
        .await
        .unwrap()
        .into_inner();
    let expected = "€".repeat(341);
    assert_eq!(expected.len(), 1_023);
    let sent = &w.rank.probe.requests()[0].documents;
    assert_eq!(sent.iter().find(|d| d.id == "m1").unwrap().text, expected);
    let hit = answer.hits.iter().find(|h| h.urn == "m1").unwrap();
    assert_eq!(hit.snippet, expected);
    assert!(answer.hits.iter().all(|h| h.snippet.len() <= 1_024));
}

/// `providers` selects; an unregistered name is refused, naming it.
#[tokio::test]
async fn providers_select_and_an_unknown_one_is_refused() {
    let mut w = world(RESERVE_MS).await;
    let mut req = ask("borrow", 10);
    req.providers = vec!["wiki".into()];
    w.client.recall(req.clone()).await.unwrap();
    assert_eq!(w.memory.probe.calls(), 0);
    assert_eq!(w.wiki.probe.calls(), 1);

    req.providers = vec!["graph".into()];
    let error = w.client.recall(req).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
    assert!(error.message().contains("graph"), "{error:?}");
    assert_eq!(w.memory.probe.calls(), 0);
    assert_eq!(w.wiki.probe.calls(), 1);
}

/// An empty query, a query over 4,096 bytes and an absent scope are refused
/// before any call.
#[tokio::test]
async fn a_bad_query_or_no_scope_is_refused_before_any_call() {
    let mut w = world(RESERVE_MS).await;
    let refused = [
        ask("", 10),
        ask(&"q".repeat(4_097), 10),
        RecallRequest {
            scope: None,
            ..ask("borrow", 10)
        },
    ];
    for req in refused {
        let error = w.client.recall(req).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
    }
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    w.client.recall(ask(&"q".repeat(4_096), 10)).await.unwrap();
}

/// A negative `limit` is refused before any call, naming the field, as memory
/// SearchMemories and wiki SearchWikiPages refuse theirs (yaadgaar #1522).
#[tokio::test]
async fn a_negative_limit_is_refused_before_any_call() {
    let mut w = world(RESERVE_MS).await;
    for limit in [-1, i32::MIN] {
        let mut req = ask("borrow", limit);
        req.require_tags = vec!["rust".into()];
        let error = w.client.recall(req).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
        assert!(error.message().contains("limit"), "{error:?}");
    }
    assert_eq!(w.memory.probe.calls() + w.wiki.probe.calls(), 0);
    assert_eq!(w.rank.probe.calls() + w.tag.expand.calls(), 0);
}

/// A sink that keeps every record line, for the thread that installs it.
#[derive(Default)]
struct Lines(Mutex<Vec<String>>);

impl yadgar_telemetry::record::Sink for Lines {
    fn write_record(&self, line: &str) -> io::Result<()> {
        self.0.lock().unwrap().push(line.to_string());
        Ok(())
    }
}

/// The call record carries `request_id::capped` of a 300-character id, and
/// `Kind::Read`. A current-thread runtime: the sink is thread-local.
#[tokio::test(flavor = "current_thread")]
async fn the_call_record_carries_the_capped_request_id_and_kind_read() {
    let w = world(RESERVE_MS).await;
    let lines = Arc::new(Lines::default());
    let _guard = yadgar_telemetry::record::set_sink(lines.clone());
    let recall = stubs::in_process(w.upstreams.clone());
    let id = "r".repeat(300);
    let mut req = ask("borrow", 10);
    req.scope.as_mut().unwrap().request_id = id.clone();
    recall.recall(Request::new(req)).await.unwrap();
    let lines = lines.0.lock().unwrap();
    let record: serde_json::Value = serde_json::from_str(
        lines
            .iter()
            .find(|l| l.contains("\"Recall\""))
            .unwrap_or_else(|| panic!("no Recall record: {lines:?}")),
    )
    .unwrap();
    let capped = yadgar_telemetry::request_id::capped(&id);
    assert_ne!(capped, id, "300 characters are over the cap");
    assert_eq!(record["request_id"], capped.as_ref(), "{record}");
    assert_eq!(
        record["kind"],
        yadgar_telemetry::pb::yadgar::telemetry::v1::Kind::Read as i32,
        "{record}"
    );
    assert_eq!(record["outcome"], "OK", "{record}");
}
