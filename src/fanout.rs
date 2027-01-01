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
use yadgar_dial::Deadline;

use crate::pb::yadgar::embed::v1::embed_service_client::EmbedServiceClient;
use crate::pb::yadgar::embed::v1::{EmbedKind, EmbedRequest, EmbedResponse};
use crate::pb::yadgar::recall::v1::retrieval_provider_service_client::RetrievalProviderServiceClient;
use crate::pb::yadgar::recall::v1::{Candidate, SearchRequest};
use crate::upstream::Dialled;

/// The part of the fan-out's remaining time the `embed` call may take: one
/// over this. See the module comment.
pub const EMBED_SHARE: u32 = 2;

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
            let result = bounded(&deadline, ceiling, Request::new(search), |r| {
                client.search(r)
            })
            .await;
            (index, answer(name, result))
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
) -> Answer {
    match result {
        Ok(response) => Answer {
            name,
            candidates: response.candidates,
            degraded: response.partial,
            failure: None,
        },
        Err(failure) => {
            tracing::warn!(provider = %name, reason = %failure.describe(), "provider degraded");
            Answer {
                name,
                candidates: Vec::new(),
                degraded: true,
                failure: Some(failure),
            }
        }
    }
}
