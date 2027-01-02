//! The gRPC surface recall serves: `RecallService` and `grpc.health.v1`.
//!
//! `Recall` (R3) runs the read path of the plan: validate, resolve the tags
//! once (step 2a, [`crate::tags`]), fan out ([`crate::fanout`]), merge and cut
//! ([`crate::merge`]), rerank through `rank` or degrade (ADR-1662), and map the
//! tag names once (step 6a). It never fails a request because `rank` failed.
//!
//! **ONE DEADLINE FOR THE WHOLE CALL (ADR-1019, ADR-1663).** The caller's
//! `grpc-timeout` is read first, less [`ANSWER_RESERVE`]. The fan-out gets that
//! less `RECALL_RANK_RESERVE_MILLISECONDS`; `rank` and `BatchGetTags` get what
//! is left. When the reserve leaves the fan-out nothing, the fan-out takes all
//! of it and `rank` is skipped (step 3). A call with no deadline is still
//! bounded: every inner call carries its chart ceiling.
//!
//! **THE HEALTH SERVICE ANSWERS `SERVING` FOR recall WHETHER OR NOT ANY
//! UPSTREAM IS UP** (ADR-0532, plan § R2). A provider that is down degrades a
//! call; it does not make recall unhealthy. A call whose every provider failed
//! answers `UNAVAILABLE` (or `DEADLINE_EXCEEDED`, step 7) on `Recall` itself.

use std::time::Duration;

use prost::Message;
use tonic::service::Routes;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::fanout::{self, bounded, Answer, Failure};
use crate::merge;
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::rank::v1::rank_service_client::RankServiceClient;
use crate::pb::yadgar::rank::v1::{RerankDocument, RerankRequest};
use crate::pb::yadgar::recall::v1::recall_service_server::{RecallService, RecallServiceServer};
use crate::pb::yadgar::recall::v1::{Hit, RecallRequest, RecallResponse, SearchRequest};
use crate::tags::{self, Filter};
use crate::upstream::{Dialled, Upstreams};

/// The `service` label on this module's call records (D67).
pub const SERVICE: &str = "recall";

/// The longest `query`, in bytes (plan step 1).
pub const QUERY_MAX_BYTES: usize = 4_096;

/// The most `exclude_urns` one request carries (plan step 1).
pub const EXCLUDE_URNS_MAX: usize = 500;

/// The hits a `limit` of 0 means (plan step 1). A negative `limit` is refused.
pub const LIMIT_UNSET: usize = 10;

/// The most hits one answer carries (plan step 1).
pub const LIMIT_MAX: usize = 50;

/// How much sooner than the caller's deadline this handler gives up, so its own
/// `DEADLINE_EXCEEDED` (or its degraded answer) leaves before tonic's server
/// timer answers `CANCELLED` for it. The same reserve as rank's and embed's
/// (rank `src/service.rs`). Decided under ADR-1804.
pub const ANSWER_RESERVE: Duration = Duration::from_millis(50);

/// The `RecallService` implementation. Holds the upstream channels.
#[derive(Debug, Clone)]
pub struct Recall {
    upstreams: Upstreams,
}

impl Recall {
    pub fn new(upstreams: Upstreams) -> Self {
        Self { upstreams }
    }

    /// The channels it calls through.
    pub fn upstreams(&self) -> &Upstreams {
        &self.upstreams
    }
}

/// The telemetry scope of a call, from the request's `Scope` (D67).
fn tel_scope(scope: Option<&Scope>) -> yadgar_telemetry::observe::Scope {
    yadgar_telemetry::observe::Scope {
        request_id: scope.map(|s| s.request_id.clone()).unwrap_or_default(),
        instance_id: scope.map(|s| s.instance_id.clone()).unwrap_or_default(),
        user_id: scope.map(|s| s.user_id.clone()).unwrap_or_default(),
        project_id: scope.map(|s| s.project_id.clone()).unwrap_or_default(),
    }
}

/// A request that passed step 1.
struct Valid<'a> {
    scope: Scope,
    limit: usize,
    selected: Vec<(String, Dialled)>,
    request: &'a RecallRequest,
}

/// Step 1: the scope, the query, `exclude_urns`, `limit` and `providers`;
/// `limit` refused when negative, else clamped.
fn validate<'a>(upstreams: &Upstreams, request: &'a RecallRequest) -> Result<Valid<'a>, Status> {
    let scope = request
        .scope
        .clone()
        .ok_or_else(|| Status::invalid_argument("scope is required"))?;
    if request.query.is_empty() {
        return Err(Status::invalid_argument("query is empty"));
    }
    if request.query.len() > QUERY_MAX_BYTES {
        return Err(Status::invalid_argument(format!(
            "query is {} bytes; at most {QUERY_MAX_BYTES}",
            request.query.len()
        )));
    }
    if request.exclude_urns.len() > EXCLUDE_URNS_MAX {
        return Err(Status::invalid_argument(format!(
            "exclude_urns holds {} entries; at most {EXCLUDE_URNS_MAX}",
            request.exclude_urns.len()
        )));
    }
    if request.limit < 0 {
        return Err(Status::invalid_argument(format!(
            "limit is {}; it must not be negative",
            request.limit
        )));
    }
    let registered = upstreams.providers();
    if let Some(unknown) = request
        .providers
        .iter()
        .find(|name| !registered.iter().any(|(n, _)| n == *name))
    {
        let names: Vec<&str> = registered.iter().map(|(n, _)| n.as_str()).collect();
        return Err(Status::invalid_argument(format!(
            "provider {unknown:?} is not registered; the registered providers are {}",
            names.join(",")
        )));
    }
    let selected = registered
        .iter()
        .filter(|(n, _)| request.providers.is_empty() || request.providers.contains(n))
        .cloned()
        .collect();
    let limit = match usize::try_from(request.limit) {
        Ok(0) | Err(_) => LIMIT_UNSET, // Err is unreachable: refused above.
        Ok(n) => n.min(LIMIT_MAX),
    };
    Ok(Valid {
        scope,
        limit,
        selected,
        request,
    })
}

/// The fan-out's deadline and whether `rank` may run (step 3): the call's
/// deadline less the reserve, or the whole of it when the reserve leaves
/// nothing, and then no rank.
fn fan_out_deadline(own: &Deadline, reserve: Duration) -> (Deadline, bool) {
    match own.remaining() {
        None => (*own, true),
        Some(left) if left > reserve => (Deadline::after(left - reserve), true),
        Some(_) => (*own, false),
    }
}

/// Step 7: every selected provider degraded and nothing came back. A call cut
/// at its bound, or answered partial and empty at it, or answered status
/// DEADLINE_EXCEEDED at it (#1547, ADR-1919 (2)), ended at the bound.
fn all_degraded(answers: &[Answer]) -> Status {
    let named: Vec<String> = answers
        .iter()
        .map(|a| match &a.failure {
            Some(failure) => format!("{} ({})", a.name, failure.describe()),
            None if a.cut => format!(
                "{} (partial, no candidates, at recall's deadline-derived bound)",
                a.name
            ),
            None => format!("{} (partial, no candidates)", a.name),
        })
        .collect();
    let every_bound = answers
        .iter()
        .all(|a| a.cut || matches!(a.failure, Some(Failure::Bound)));
    let what = named.join(", ");
    if every_bound {
        Status::deadline_exceeded(format!(
            "every provider ended at recall's deadline-derived bound with no candidates: {what}"
        ))
    } else {
        Status::unavailable(format!(
            "every provider degraded and none returned a candidate: {what}"
        ))
    }
}

impl Recall {
    /// The read path, under `own` (the caller's deadline less
    /// [`ANSWER_RESERVE`]).
    async fn answer(
        &self,
        own: Deadline,
        request: RecallRequest,
    ) -> Result<RecallResponse, Status> {
        let valid = validate(&self.upstreams, &request)?;
        let filter = tags::expand(
            self.upstreams.tag(),
            &own,
            &valid.scope,
            &valid.request.require_tags,
        )
        .await?;
        let require_tag_sets = match filter {
            Filter::MatchesNothing => return Ok(RecallResponse::default()),
            Filter::Sets(sets) => sets,
            Filter::None => Vec::new(),
        };
        let search = SearchRequest {
            scope: Some(valid.scope.clone()),
            query_text: request.query.clone(),
            limit: self.upstreams.provider_limit() as i32,
            exclude_urns: request.exclude_urns.clone(),
            require_tag_sets,
            ..Default::default()
        };
        let (fan_out, rank_allowed) = fan_out_deadline(&own, self.upstreams.rank_reserve());
        let answers = fanout::search(&valid.selected, &search, fan_out).await;
        let degraded_providers: Vec<String> = answers
            .iter()
            .filter(|a| a.degraded)
            .map(|a| a.name.clone())
            .collect();
        let order: Vec<String> = answers.iter().map(|a| a.name.clone()).collect();
        let pool = merge::union(
            answers
                .iter()
                .map(|a| (a.name.clone(), a.candidates.clone()))
                .collect(),
        );
        if pool.is_empty() && degraded_providers.len() == answers.len() {
            return Err(all_degraded(&answers));
        }
        let (hits, reranked) = self.order(&own, &valid, &pool, &order, rank_allowed).await;
        let (tag_rows, warnings) =
            tags::names(self.upstreams.tag(), &own, &valid.scope, &hits).await;
        Ok(RecallResponse {
            hits,
            degraded_providers,
            reranked,
            tag_rows,
            warnings,
        })
    }

    /// Steps 5 and 6: `rank`'s order when it answers in time, else the
    /// degraded order. An empty pool makes no call.
    async fn order(
        &self,
        own: &Deadline,
        valid: &Valid<'_>,
        pool: &[merge::Merged],
        order: &[String],
        rank_allowed: bool,
    ) -> (Vec<Hit>, bool) {
        if !pool.is_empty() && rank_allowed {
            if let Some(hits) = self.rerank(own, valid, pool).await {
                return (hits, true);
            }
        }
        let order: Vec<&str> = order.iter().map(String::as_str).collect();
        (merge::interleaved(pool, &order, valid.limit), false)
    }

    /// Step 5: one `Rerank` of the pool. `None` on any failure, which degrades
    /// (ADR-1662: "recall never fails a request because rank failed").
    async fn rerank(
        &self,
        own: &Deadline,
        valid: &Valid<'_>,
        pool: &[merge::Merged],
    ) -> Option<Vec<Hit>> {
        let rank = self.upstreams.rank();
        let mut client = RankServiceClient::new(rank.channel().clone());
        let request = Request::new(RerankRequest {
            scope: Some(valid.scope.clone()),
            query: valid.request.query.clone(),
            documents: pool
                .iter()
                .map(|m| RerankDocument {
                    id: m.candidate.urn.clone(),
                    text: m.candidate.snippet.clone(),
                })
                .collect(),
        });
        match bounded(own, rank.request_timeout(), request, |r| client.rerank(r)).await {
            Ok(response) => {
                let hits = merge::reranked(pool, &response.ranked, valid.limit);
                if hits.is_none() {
                    tracing::warn!("rank did not score every candidate; degrading");
                }
                hits
            }
            Err(failure) => {
                tracing::warn!(reason = %failure.describe(), "rank degraded; reranked = false");
                None
            }
        }
    }
}

#[tonic::async_trait]
impl RecallService for Recall {
    async fn recall(
        &self,
        request: Request<RecallRequest>,
    ) -> Result<Response<RecallResponse>, Status> {
        // Read FIRST, so the reserve is measured from as near tonic's own timer
        // as this handler can get.
        let incoming = Deadline::of(&request);
        let own = match incoming.remaining() {
            Some(left) => Deadline::after(left.saturating_sub(ANSWER_RESERVE)),
            None => Deadline::none(),
        };
        let req = request.into_inner();
        let call = Call::start(SERVICE, "Recall", Kind::Read, tel_scope(req.scope.as_ref()));
        let work = async {
            let answer = match own.remaining() {
                Some(left) => tokio::time::timeout(left, self.answer(own, req))
                    .await
                    .unwrap_or_else(|_| {
                        Err(Status::deadline_exceeded(
                            "recall's deadline passed before it could answer",
                        ))
                    }),
                None => self.answer(own, req).await,
            };
            answer.map(Response::new)
        };
        call.run(
            work,
            |response: &Response<RecallResponse>| Outcome {
                status: "OK",
                encoded_bytes: Some(response.get_ref().encoded_len() as u64),
                rows: u32::try_from(response.get_ref().hits.len()).unwrap_or(u32::MAX),
                ..Default::default()
            },
            status_name,
        )
        .await
    }
}

/// The routes the listener serves: `RecallService` and `grpc.health.v1`, with
/// `yadgar.recall.v1.RecallService` and the overall `""` service both
/// `SERVING`.
pub async fn routes(upstreams: Upstreams) -> Routes {
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter.set_serving::<RecallServiceServer<Recall>>().await;
    Routes::new(RecallServiceServer::new(Recall::new(upstreams))).add_service(health)
}
