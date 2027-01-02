//! Step 3 and step 4 of the read path: `Search` on every selected provider in
//! parallel, each under its bound, and what each call came back with.
//!
//! **EVERY INNER CALL GOES THROUGH [`bounded`]**, which stamps the bound as
//! the call's `grpc-timeout` (ADR-1019) and cuts the call there itself. It
//! reports a call cut at its bound apart from a call that FAILED: step 7
//! answers `DEADLINE_EXCEEDED` only when every provider ended at `recall`'s own
//! deadline-derived bound, so a provider that answered `DEADLINE_EXCEEDED` by
//! itself, early, is an ordinary failure and does not count.
//!
//! **AN EMPTY PARTIAL ANSWER AT THE BOUND IS A CUT TOO (#1547).** A real
//! provider cut by the deadline answers OK with `partial = true` (recall.proto
//! `SearchResponse.partial`, ADR-1725, memory plan M12), and dial's margin makes
//! that answer arrive about [`DEADLINE_MARGIN`] BEFORE recall's bound. An answer
//! that is partial, has no candidates, and arrives within [`CUT_WINDOW`] of the
//! bound ([`cut_at_bound`]) ended because the bound passed, so step 7 counts it
//! with [`Failure::Bound`]. A partial answer earlier than that, or one that
//! carries candidates, is an ordinary degraded provider.
//!
//! **SO IS A DEADLINE_EXCEEDED AT THE BOUND (#1547 option (b), ADR-1919 (2)).**
//! A provider cut by the caller's own deadline passes the cut through as
//! status `DEADLINE_EXCEEDED`, and it too arrives within [`CUT_WINDOW`] of the
//! bound. [`deadline_at_bound`] counts that status as a cut for step 7. The
//! same status earlier than the window is the provider's own failure and
//! stays [`Failure::Status`]. Old providers that answer partial and empty at
//! the bound still count through [`cut_at_bound`].
//!
//! **THE CALLS RUN AS TASKS OF A `JoinSet`**, which aborts them when it is
//! dropped. When tonic drops this handler (the caller went away), every
//! `Search` still in flight is dropped with it, and its stream is reset.
//!
//! **STEP 2, THE QUERY EMBEDDING (R4, ADR-1664), RUNS INSIDE THE FAN-OUT.** A
//! provider that wants an embedding ([`Dialled::embed`]) waits for one shared
//! `embed` call before its `Search`; a provider that does not want one is
//! called at once and never waits for `embed`. The first waiting provider makes
//! the call and the others take its answer, so `embed` is called at most once
//! per query, and not at all when no selected provider wants a vector. Any
//! failure (a status, the bound, or an answer `recall` cannot use) sends those
//! providers an empty `query_embedding`: they fall back to their lexical arm.
//! `embed` is not a provider, so it never reaches `degraded_providers`.
//!
//! **THE `embed` CALL GETS AT MOST [`EMBED_SHARE`] OF THE FAN-OUT'S TIME.**
//! Bounding it by the whole remaining time would leave the waiting providers
//! nothing to search in. Decided under ADR-1804: half, so a vector-wanting
//! provider always keeps at least half of the fan-out's time. R0 measured the
//! query embedding at 15.6 ms p99 (ADR-1875), so a healthy `embed` answers far
//! inside the share.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::OnceCell;
use tonic::{Code, Request, Status};
use yadgar_dial::{Deadline, DEADLINE_MARGIN};

use crate::pb::yadgar::embed::v1::embed_service_client::EmbedServiceClient;
use crate::pb::yadgar::embed::v1::{EmbedKind, EmbedRequest, EmbedResponse};
use crate::pb::yadgar::recall::v1::retrieval_provider_service_client::RetrievalProviderServiceClient;
use crate::pb::yadgar::recall::v1::{Candidate, SearchRequest};
use crate::upstream::Dialled;

/// The part of the fan-out's remaining time the `embed` call may take: one
/// over this. See the module comment.
pub const EMBED_SHARE: u32 = 2;

/// How close to its bound an empty partial answer must arrive to count as cut
/// by the deadline: dial's margin at the provider, once more for one hop
/// further down (memory to memory-db, graph to graph-db), plus 25 ms for the
/// network. Decided under ADR-1804 (#1547). See [`cut_at_bound`].
pub const CUT_WINDOW: Duration = Duration::from_millis(2 * DEADLINE_MARGIN.as_millis() as u64 + 25);

/// Whether an OK answer ended because the bound passed (#1547): partial, no
/// candidates, and arrived at or after `expires − CUT_WINDOW`.
pub fn cut_at_bound(partial: bool, candidates: usize, arrived: Instant, expires: Instant) -> bool {
    partial && candidates == 0 && near_bound(arrived, expires)
}

/// Whether a failed call ended because the bound passed (#1547 option (b),
/// ADR-1919 (2)): the provider answered status `DEADLINE_EXCEEDED` at or after
/// `expires − CUT_WINDOW`.
pub fn deadline_at_bound(failure: &Failure, arrived: Instant, expires: Instant) -> bool {
    matches!(failure, Failure::Status(status) if status.code() == Code::DeadlineExceeded)
        && near_bound(arrived, expires)
}

/// At or after `expires − CUT_WINDOW`.
fn near_bound(arrived: Instant, expires: Instant) -> bool {
    arrived + CUT_WINDOW >= expires
}

/// The query vector and its checkpoint digest, or two empties (the lexical
/// fallback).
type Vector = (Vec<f32>, String);

/// Why an inner call gave no answer.
#[derive(Debug)]
pub enum Failure {
    /// It ended because its bound passed: `recall`'s own deadline-derived
    /// bound, or no time was left to send it at all.
    Bound,
    /// The upstream (or the transport to it) answered this status.
    Status(Status),
}

impl Failure {
    /// The gRPC code name, for a message or a warning.
    pub fn code_name(&self) -> &'static str {
        match self {
            Failure::Bound => "DEADLINE_EXCEEDED",
            Failure::Status(status) => yadgar_telemetry::grpc::status_name(status),
        }
    }

    /// One line for a message that names the provider.
    pub fn describe(&self) -> String {
        match self {
            Failure::Bound => "cut off at recall's deadline-derived bound".to_string(),
            Failure::Status(status) => format!(
                "{}: {}",
                yadgar_telemetry::grpc::status_name(status),
                status.message()
            ),
        }
    }
}

/// Run one inner call under `deadline` and `ceiling`: stamp the bound as its
/// `grpc-timeout`, and cut it at the bound.
///
/// tonic reports its own timer as `CANCELLED`; one that arrives once the bound
/// has passed is that timer, and counts as [`Failure::Bound`].
pub async fn bounded<U, T, F, Fut>(
    deadline: &Deadline,
    ceiling: Duration,
    mut request: Request<U>,
    f: F,
) -> Result<T, Failure>
where
    F: FnOnce(Request<U>) -> Fut,
    Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
{
    let bound = deadline
        .apply(ceiling, &mut request)
        .map_err(|_| Failure::Bound)?;
    let expires = Instant::now() + bound;
    match tokio::time::timeout(bound, f(request)).await {
        Err(_) => Err(Failure::Bound),
        Ok(Err(status)) if status.code() == Code::Cancelled && Instant::now() >= expires => {
            Err(Failure::Bound)
        }
        Ok(Err(status)) => Err(Failure::Status(status)),
        Ok(Ok(response)) => Ok(response.into_inner()),
    }
}

/// What one provider's `Search` came back with.
#[derive(Debug)]
pub struct Answer {
    pub name: String,
    /// The candidates, empty on a failure.
    pub candidates: Vec<Candidate>,
    /// `partial = true`, or a failure: the name goes in `degraded_providers`.
    pub degraded: bool,
    /// Why the call failed, if it did.
    pub failure: Option<Failure>,
    /// It answered partial and empty at its bound ([`cut_at_bound`]), or
    /// status `DEADLINE_EXCEEDED` at it ([`deadline_at_bound`]): for step 7 it
    /// ended at the bound, like [`Failure::Bound`].
    pub cut: bool,
}

/// `Search` every provider in `selected` in parallel, each with a copy of
/// `request`, under `deadline` and the provider's own ceiling. The answers
/// come back in the order of `selected`, which is registration order.
pub async fn search(
    selected: &[(String, Dialled)],
    request: &SearchRequest,
    deadline: Deadline,
) -> Vec<Answer> {
    let vector: Arc<OnceCell<Vector>> = Arc::new(OnceCell::new());
    let mut set = tokio::task::JoinSet::new();
    for (index, (name, dialled)) in selected.iter().enumerate() {
        let name = name.clone();
        let channel = dialled.channel().clone();
        let ceiling = dialled.request_timeout();
        let embed = dialled.embed().cloned();
        let vector = vector.clone();
        let mut search = request.clone();
        set.spawn(async move {
            if let Some(embed) = embed {
                let (values, checkpoint) = vector
                    .get_or_init(|| query_vector(&embed, &search, deadline))
                    .await
                    .clone();
                search.query_embedding = values;
                search.query_embedding_checkpoint_sha256 = checkpoint;
            }
            let mut client = RetrievalProviderServiceClient::new(channel);
            let expires = Instant::now() + deadline.bound(ceiling);
            let result = bounded(&deadline, ceiling, Request::new(search), |r| {
                client.search(r)
            })
            .await;
            (index, answer(name, result, expires))
        });
    }
    let mut answers: Vec<(usize, Answer)> = Vec::with_capacity(selected.len());
    while let Some(joined) = set.join_next().await {
        // A task only ends early by panicking; that is a bug to surface, not
        // a degraded provider to hide.
        answers.push(joined.expect("a Search task panicked"));
    }
    answers.sort_by_key(|(index, _)| *index);
    answers.into_iter().map(|(_, a)| a).collect()
}

/// Step 2: one `Embed(QUERY, [query_text])`, under [`EMBED_SHARE`] of
/// `deadline` and `embed`'s own ceiling. Two empties on any failure.
async fn query_vector(embed: &Dialled, search: &SearchRequest, deadline: Deadline) -> Vector {
    let share = match deadline.remaining() {
        Some(left) => Deadline::after(left / EMBED_SHARE),
        None => deadline,
    };
    let request = Request::new(EmbedRequest {
        scope: search.scope.clone(),
        kind: EmbedKind::Query as i32,
        texts: vec![search.query_text.clone()],
    });
    let mut client = EmbedServiceClient::new(embed.channel().clone());
    match bounded(&share, embed.request_timeout(), request, |r| {
        client.embed(r)
    })
    .await
    {
        Ok(response) => usable(response).unwrap_or_else(|why| {
            tracing::warn!(
                reason = why,
                "embed answered a vector recall cannot use; lexical only"
            );
            (Vec::new(), String::new())
        }),
        Err(failure) => {
            tracing::warn!(reason = %failure.describe(), "embed failed; lexical only");
            (Vec::new(), String::new())
        }
    }
}

/// The one vector and its checkpoint from an `Embed` answer, or why it cannot
/// be used: not exactly one embedding, an empty vector, or no checkpoint.
fn usable(response: EmbedResponse) -> Result<Vector, &'static str> {
    if response.checkpoint_sha256.is_empty() {
        return Err("no checkpoint_sha256");
    }
    let [embedding] = <[_; 1]>::try_from(response.embeddings)
        .map_err(|_| "not exactly one embedding for one text")?;
    if embedding.values.is_empty() {
        return Err("an empty vector");
    }
    Ok((embedding.values, response.checkpoint_sha256))
}

fn answer(
    name: String,
    result: Result<crate::pb::yadgar::recall::v1::SearchResponse, Failure>,
    expires: Instant,
) -> Answer {
    match result {
        Ok(response) => Answer {
            cut: cut_at_bound(
                response.partial,
                response.candidates.len(),
                Instant::now(),
                expires,
            ),
            name,
            candidates: response.candidates,
            degraded: response.partial,
            failure: None,
        },
        Err(failure) => {
            tracing::warn!(provider = %name, reason = %failure.describe(), "provider degraded");
            Answer {
                cut: deadline_at_bound(&failure, Instant::now(), expires),
                name,
                candidates: Vec::new(),
                degraded: true,
                failure: Some(failure),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUND: Duration = Duration::from_millis(400);

    #[test]
    fn an_empty_partial_answer_at_the_margin_is_a_cut() {
        let sent = Instant::now();
        let expires = sent + BOUND;
        assert!(cut_at_bound(true, 0, expires - DEADLINE_MARGIN, expires));
        assert!(cut_at_bound(
            true,
            0,
            expires - 2 * DEADLINE_MARGIN,
            expires
        ));
        assert!(cut_at_bound(true, 0, expires - CUT_WINDOW, expires));
        assert!(cut_at_bound(true, 0, expires, expires));
    }

    #[test]
    fn an_early_partial_answer_is_not_a_cut() {
        let sent = Instant::now();
        let expires = sent + BOUND;
        let just_early = expires - CUT_WINDOW - Duration::from_millis(1);
        assert!(!cut_at_bound(true, 0, just_early, expires));
        assert!(!cut_at_bound(true, 0, sent, expires));
    }

    #[test]
    fn a_partial_answer_with_candidates_is_not_a_cut() {
        let expires = Instant::now() + BOUND;
        assert!(!cut_at_bound(true, 1, expires - DEADLINE_MARGIN, expires));
    }

    fn status(code: Code) -> Failure {
        Failure::Status(Status::new(code, "stub"))
    }

    #[test]
    fn a_deadline_exceeded_at_the_margin_is_a_cut() {
        let expires = Instant::now() + BOUND;
        let deadline = status(Code::DeadlineExceeded);
        assert!(deadline_at_bound(
            &deadline,
            expires - DEADLINE_MARGIN,
            expires
        ));
        assert!(deadline_at_bound(
            &deadline,
            expires - 2 * DEADLINE_MARGIN,
            expires
        ));
        assert!(deadline_at_bound(&deadline, expires - CUT_WINDOW, expires));
        assert!(deadline_at_bound(&deadline, expires, expires));
    }

    #[test]
    fn an_early_deadline_exceeded_is_not_a_cut() {
        let sent = Instant::now();
        let expires = sent + BOUND;
        let deadline = status(Code::DeadlineExceeded);
        let just_early = expires - CUT_WINDOW - Duration::from_millis(1);
        assert!(!deadline_at_bound(&deadline, just_early, expires));
        assert!(!deadline_at_bound(&deadline, sent, expires));
    }

    #[test]
    fn another_status_at_the_bound_is_not_a_cut() {
        let expires = Instant::now() + BOUND;
        for code in [Code::Unavailable, Code::Cancelled, Code::Internal] {
            assert!(!deadline_at_bound(
                &status(code),
                expires - DEADLINE_MARGIN,
                expires
            ));
        }
    }

    #[test]
    fn recalls_own_bound_is_not_counted_here() {
        // Failure::Bound already ends at the bound; this check is only for a
        // status the provider answered.
        let expires = Instant::now() + BOUND;
        assert!(!deadline_at_bound(&Failure::Bound, expires, expires));
    }

    #[test]
    fn a_whole_answer_is_not_a_cut() {
        let expires = Instant::now() + BOUND;
        assert!(!cut_at_bound(false, 0, expires - DEADLINE_MARGIN, expires));
    }
}
