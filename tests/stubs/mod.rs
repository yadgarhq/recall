//! In-process upstreams for `Recall` (R3): `ProviderStub("memory")`,
//! `ProviderStub("wiki")`, `RankStub`, `TagStub` and (R4) `EmbedStub`, each a
//! REAL tonic server on
//! a loopback port, and `recall` itself served over a real listener in front of
//! them, so the `grpc-timeout` a test sends goes through tonic exactly as it
//! does in a pod.
//!
//! Registration order is `memory,wiki`. The registry is read through
//! `Registry::from_lookup` and dialled through `connect_all`, the same path
//! `main` takes, so the lazy dials (ADR-0532) are the real ones.
//!
//! **EVERY STUB RECORDS WHAT IT WAS ASKED AND WHETHER IT FINISHED.** A probe
//! keeps each request with the deadline it arrived with, counts the calls that
//! ran to the end, and counts the calls whose handler was dropped before that
//! (a drop guard). A deadline case asserts that a call was CANCELLED, not only
//! the status `recall` answered.

// Each test target compiles its own copy of this module and uses a subset of it.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status};

use yadgar_recall::pb::yadgar::common::v1::Scope;
use yadgar_recall::pb::yadgar::embed::v1::embed_service_server::{
    EmbedService, EmbedServiceServer,
};
use yadgar_recall::pb::yadgar::embed::v1::{EmbedRequest, EmbedResponse, Embedding};
use yadgar_recall::pb::yadgar::rank::v1::rank_service_server::{RankService, RankServiceServer};
use yadgar_recall::pb::yadgar::rank::v1::{RankedDocument, RerankRequest, RerankResponse};
use yadgar_recall::pb::yadgar::recall::v1::recall_service_client::RecallServiceClient;
use yadgar_recall::pb::yadgar::recall::v1::retrieval_provider_service_server::{
    RetrievalProviderService, RetrievalProviderServiceServer,
};
use yadgar_recall::pb::yadgar::recall::v1::{
    Candidate, RecallRequest, SearchRequest, SearchResponse,
};
use yadgar_recall::pb::yadgar::tag::v1::{Tag, TagExpansion, TagIdSet};
use yadgar_recall::pb::yadgar::tagapi::v1::tag_service_server::{TagService, TagServiceServer};
use yadgar_recall::pb::yadgar::tagapi::v1::{
    AliasTagRequest, AliasTagResponse, BatchGetTagsRequest, BatchGetTagsResponse,
    ExpandTagsRequest, ExpandTagsResponse, ListTagsRequest, ListTagsResponse, PromoteTagRequest,
    PromoteTagResponse, ResolveTagsRequest, ResolveTagsResponse, RetireTagRequest,
    RetireTagResponse,
};
use yadgar_recall::registry::Registry;
use yadgar_recall::service::Recall;
use yadgar_recall::upstream::{connect_all, Upstreams};

/// What one stub saw: each request with the deadline it arrived with, the calls
/// that finished, and the calls dropped before they finished.
pub struct Probe<R> {
    seen: Mutex<Vec<(R, Option<Duration>)>>,
    completed: AtomicUsize,
    cancelled: AtomicUsize,
}

impl<R: Clone> Probe<R> {
    fn new() -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            completed: AtomicUsize::new(0),
            cancelled: AtomicUsize::new(0),
        }
    }

    /// Record a request and arm the guard that tells finished from dropped.
    fn enter<'a>(&'a self, request: &Request<R>) -> Guard<'a, R> {
        let remaining = yadgar_dial::Deadline::of(request).remaining();
        self.seen
            .lock()
            .unwrap()
            .push((request.get_ref().clone(), remaining));
        Guard {
            probe: self,
            done: false,
        }
    }

    /// Every request, in arrival order.
    pub fn requests(&self) -> Vec<R> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|(r, _)| r.clone())
            .collect()
    }

    /// The deadline each request arrived with.
    pub fn deadlines(&self) -> Vec<Option<Duration>> {
        self.seen.lock().unwrap().iter().map(|(_, d)| *d).collect()
    }

    pub fn calls(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    pub fn completed(&self) -> usize {
        self.completed.load(Ordering::SeqCst)
    }

    pub fn cancelled(&self) -> usize {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Counts a handler as cancelled when it is dropped before [`Guard::finish`].
struct Guard<'a, R> {
    probe: &'a Probe<R>,
    done: bool,
}

impl<R> Guard<'_, R> {
    fn finish(mut self) {
        self.done = true;
        self.probe.completed.fetch_add(1, Ordering::SeqCst);
    }
}

impl<R> Drop for Guard<'_, R> {
    fn drop(&mut self) {
        if !self.done {
            self.probe.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A stub as a tonic service: the orphan rule forbids implementing the
/// generated traits on `Arc<_>` directly.
pub struct Svc<T>(Arc<T>);

impl<T> std::ops::Deref for Svc<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

/// A candidate with a recognisable snippet.
pub fn cand(urn: &str, provider_score: f64) -> Candidate {
    Candidate {
        urn: urn.to_string(),
        snippet: format!("snippet of {urn}"),
        provider_score,
        ..Default::default()
    }
}

/// How a provider answers.
#[derive(Clone)]
pub struct ProviderAnswer {
    pub result: Result<(Vec<Candidate>, bool), (Code, String)>,
    pub delay: Duration,
    /// Answer this long before the deadline the request arrived with, in
    /// place of `delay`: how a real provider answers when its own inner call
    /// is cut by dial's margin (#1547).
    pub lead: Option<Duration>,
}

pub struct ProviderStub {
    pub name: &'static str,
    pub probe: Probe<SearchRequest>,
    answer: Mutex<ProviderAnswer>,
}

impl ProviderStub {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            probe: Probe::new(),
            answer: Mutex::new(ProviderAnswer {
                result: Ok((Vec::new(), false)),
                delay: Duration::ZERO,
                lead: None,
            }),
        })
    }

    /// Answer OK with `candidates`, not partial.
    pub fn returns(&self, candidates: Vec<Candidate>) {
        self.answer.lock().unwrap().result = Ok((candidates, false));
    }

    /// Answer OK with `candidates` and `partial = true`.
    pub fn returns_partial(&self, candidates: Vec<Candidate>) {
        self.answer.lock().unwrap().result = Ok((candidates, true));
    }

    /// Answer `code` with a message naming this stub.
    pub fn fails(&self, code: Code) {
        let message = format!("{} stub refuses", self.name);
        self.answer.lock().unwrap().result = Err((code, message));
    }

    pub fn delay(&self, delay: Duration) {
        self.answer.lock().unwrap().delay = delay;
    }

    /// Answer `lead` before the deadline the request arrives with (at once
    /// when less is left, or after `delay` when it carries none).
    pub fn answers_before_deadline(&self, lead: Duration) {
        self.answer.lock().unwrap().lead = Some(lead);
    }
}

#[tonic::async_trait]
impl RetrievalProviderService for Svc<ProviderStub> {
    async fn search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        let guard = self.probe.enter(&request);
        let answer = self.answer.lock().unwrap().clone();
        let remaining = yadgar_dial::Deadline::of(&request).remaining();
        let wait = match (answer.lead, remaining) {
            (Some(lead), Some(left)) => left.saturating_sub(lead),
            _ => answer.delay,
        };
        tokio::time::sleep(wait).await;
        guard.finish();
        match answer.result {
            Ok((candidates, partial)) => Ok(Response::new(SearchResponse {
                candidates,
                partial,
            })),
            Err((code, message)) => Err(Status::new(code, message)),
        }
    }
}

/// How `rank` answers: a score per id (0 for an id it was not given one for).
#[derive(Clone)]
pub struct RankAnswer {
    pub result: Result<HashMap<String, f64>, Code>,
    pub delay: Duration,
}

pub struct RankStub {
    pub probe: Probe<RerankRequest>,
    answer: Mutex<RankAnswer>,
}

impl RankStub {
    pub fn scores(&self, scores: &[(&str, f64)]) {
        self.answer.lock().unwrap().result =
            Ok(scores.iter().map(|(id, s)| (id.to_string(), *s)).collect());
    }

    pub fn fails(&self, code: Code) {
        self.answer.lock().unwrap().result = Err(code);
    }

    pub fn delay(&self, delay: Duration) {
        self.answer.lock().unwrap().delay = delay;
    }
}

#[tonic::async_trait]
impl RankService for Svc<RankStub> {
    async fn rerank(
        &self,
        request: Request<RerankRequest>,
    ) -> Result<Response<RerankResponse>, Status> {
        let guard = self.probe.enter(&request);
        let answer = self.answer.lock().unwrap().clone();
        tokio::time::sleep(answer.delay).await;
        guard.finish();
        let scores = answer
            .result
            .map_err(|code| Status::new(code, "rank stub refuses"))?;
        let mut ranked: Vec<RankedDocument> = request
            .get_ref()
            .documents
            .iter()
            .map(|d| RankedDocument {
                id: d.id.clone(),
                score: scores.get(&d.id).copied().unwrap_or(0.0),
                truncated: false,
            })
            .collect();
        ranked.sort_by(|a, b| b.score.total_cmp(&a.score));
        Ok(Response::new(RerankResponse {
            ranked,
            model: "stub".into(),
            checkpoint_sha256: "0".repeat(64),
        }))
    }
}

/// How `tag` answers `ExpandTags`: an id set per name, or a status.
pub type Expansion = Result<HashMap<String, Vec<String>>, (Code, String)>;

pub struct TagStub {
    pub expand: Probe<ExpandTagsRequest>,
    pub batch: Probe<BatchGetTagsRequest>,
    expansion: Mutex<Option<Expansion>>,
    /// When set, `ExpandTags` answers exactly these, whatever it was asked.
    raw: Mutex<Option<Vec<TagExpansion>>>,
    batch_fails: Mutex<Option<Code>>,
    expand_delay: Mutex<Duration>,
    batch_delay: Mutex<Duration>,
}

impl TagStub {
    /// `ExpandTags` answers these sets; a name not listed expands to nothing.
    pub fn expands(&self, sets: &[(&str, &[&str])]) {
        let map = sets
            .iter()
            .map(|(n, ids)| (n.to_string(), ids.iter().map(|i| i.to_string()).collect()))
            .collect();
        *self.expansion.lock().unwrap() = Some(Ok(map));
    }

    /// `ExpandTags` answers `code` with this stub's own message.
    pub fn expand_fails(&self, code: Code, message: &str) {
        *self.expansion.lock().unwrap() = Some(Err((code, message.to_string())));
    }

    pub fn batch_fails(&self, code: Code) {
        *self.batch_fails.lock().unwrap() = Some(code);
    }

    /// `ExpandTags` answers exactly `expansions` (name, ids), whatever it was
    /// asked: a tag that answers fewer expansions than names.
    pub fn expands_raw(&self, expansions: &[(&str, &[&str])]) {
        let raw = expansions
            .iter()
            .map(|(name, ids)| TagExpansion {
                name: name.to_string(),
                canonical_id: ids.first().map(|i| i.to_string()).unwrap_or_default(),
                ids: Some(TagIdSet {
                    ids: ids.iter().map(|i| i.to_string()).collect(),
                }),
            })
            .collect();
        *self.raw.lock().unwrap() = Some(raw);
    }

    pub fn expand_delay(&self, delay: Duration) {
        *self.expand_delay.lock().unwrap() = delay;
    }

    pub fn batch_delay(&self, delay: Duration) {
        *self.batch_delay.lock().unwrap() = delay;
    }
}

/// The row `TagStub` answers for an id: its name is the id with `name:` before it.
pub fn tag_row(id: &str) -> Tag {
    Tag {
        name: format!("name:{id}"),
        ..Default::default()
    }
}

#[tonic::async_trait]
impl TagService for Svc<TagStub> {
    async fn expand_tags(
        &self,
        request: Request<ExpandTagsRequest>,
    ) -> Result<Response<ExpandTagsResponse>, Status> {
        let guard = self.expand.enter(&request);
        let delay = *self.expand_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        guard.finish();
        if let Some(expansions) = self.raw.lock().unwrap().clone() {
            return Ok(Response::new(ExpandTagsResponse { expansions }));
        }
        let expansion = self.expansion.lock().unwrap().clone();
        let map = match expansion {
            Some(Ok(map)) => map,
            Some(Err((code, message))) => return Err(Status::new(code, message)),
            None => HashMap::new(),
        };
        let expansions = request
            .get_ref()
            .tags
            .iter()
            .map(|name| {
                let ids = map.get(name).cloned().unwrap_or_default();
                TagExpansion {
                    name: name.clone(),
                    canonical_id: ids.first().cloned().unwrap_or_default(),
                    ids: Some(TagIdSet { ids }),
                }
            })
            .collect();
        Ok(Response::new(ExpandTagsResponse { expansions }))
    }

    async fn batch_get_tags(
        &self,
        request: Request<BatchGetTagsRequest>,
    ) -> Result<Response<BatchGetTagsResponse>, Status> {
        let guard = self.batch.enter(&request);
        let delay = *self.batch_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        guard.finish();
        if let Some(code) = *self.batch_fails.lock().unwrap() {
            return Err(Status::new(code, "tag stub refuses BatchGetTags"));
        }
        let tags = request.get_ref().ids.iter().map(|id| tag_row(id)).collect();
        Ok(Response::new(BatchGetTagsResponse {
            tags,
            unknown_ids: Vec::new(),
        }))
    }

    async fn resolve_tags(
        &self,
        _: Request<ResolveTagsRequest>,
    ) -> Result<Response<ResolveTagsResponse>, Status> {
        Err(Status::unimplemented("recall never resolves"))
    }
    async fn list_tags(
        &self,
        _: Request<ListTagsRequest>,
    ) -> Result<Response<ListTagsResponse>, Status> {
        Err(Status::unimplemented("recall never lists"))
    }
    async fn promote_tag(
        &self,
        _: Request<PromoteTagRequest>,
    ) -> Result<Response<PromoteTagResponse>, Status> {
        Err(Status::unimplemented("recall never writes"))
    }
    async fn alias_tag(
        &self,
        _: Request<AliasTagRequest>,
    ) -> Result<Response<AliasTagResponse>, Status> {
        Err(Status::unimplemented("recall never writes"))
    }
    async fn retire_tag(
        &self,
        _: Request<RetireTagRequest>,
    ) -> Result<Response<RetireTagResponse>, Status> {
        Err(Status::unimplemented("recall never writes"))
    }
}

/// The vector `EmbedStub` answers with unless a case sets its own.
pub const VECTOR: [f32; 3] = [0.6, 0.0, 0.8];

/// The checkpoint `EmbedStub` answers with unless a case sets its own.
pub const CHECKPOINT: &str = "c0ffee";

/// How `embed` answers: one embedding per text, or a status.
#[derive(Clone)]
pub struct EmbedAnswer {
    pub result: Result<EmbedResponse, Code>,
    pub delay: Duration,
}

pub struct EmbedStub {
    pub probe: Probe<EmbedRequest>,
    answer: Mutex<EmbedAnswer>,
}

impl EmbedStub {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            probe: Probe::new(),
            answer: Mutex::new(EmbedAnswer {
                result: Ok(EmbedResponse {
                    embeddings: vec![Embedding {
                        values: VECTOR.to_vec(),
                        truncated: false,
                    }],
                    model: "stub/model".into(),
                    checkpoint_sha256: CHECKPOINT.into(),
                    dimensions: VECTOR.len() as u32,
                }),
                delay: Duration::ZERO,
            }),
        })
    }

    /// Answer `response` as given (a malformed one included).
    pub fn answers(&self, response: EmbedResponse) {
        self.answer.lock().unwrap().result = Ok(response);
    }

    pub fn fails(&self, code: Code) {
        self.answer.lock().unwrap().result = Err(code);
    }

    pub fn delay(&self, delay: Duration) {
        self.answer.lock().unwrap().delay = delay;
    }
}

#[tonic::async_trait]
impl EmbedService for Svc<EmbedStub> {
    async fn embed(
        &self,
        request: Request<EmbedRequest>,
    ) -> Result<Response<EmbedResponse>, Status> {
        let guard = self.probe.enter(&request);
        let answer = self.answer.lock().unwrap().clone();
        tokio::time::sleep(answer.delay).await;
        guard.finish();
        answer
            .result
            .map(Response::new)
            .map_err(|code| Status::new(code, "embed stub refuses"))
    }
}

/// Serve `router` on a fresh loopback port and return the port.
async fn serve(router: tonic::transport::server::Router) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(router.serve_with_incoming(TcpListenerStream::new(listener)));
    port
}

/// The four upstreams and a client to `recall` in front of them.
pub struct World {
    pub memory: Arc<ProviderStub>,
    pub wiki: Arc<ProviderStub>,
    pub rank: Arc<RankStub>,
    pub tag: Arc<TagStub>,
    pub embed: Arc<EmbedStub>,
    pub upstreams: Upstreams,
    pub client: RecallServiceClient<Channel>,
}

/// The chart ceiling every upstream gets unless a case sets its own, in seconds.
pub const CEILINGS: [u64; 4] = [15, 15, 15, 15];

/// The registry a pod renders, with `memory`, `wiki`, `rank` and `tag` on the
/// given ports and ceilings (seconds), and `RECALL_RANK_RESERVE_MILLISECONDS`
/// = `reserve_ms`.
pub fn registry(ports: [u16; 4], ceilings: [u64; 4], reserve_ms: u64) -> Registry {
    registry_at(["127.0.0.1"; 4], ports, ceilings, reserve_ms)
}

/// [`registry`] with each upstream's host as well.
pub fn registry_at(
    hosts: [&str; 4],
    ports: [u16; 4],
    ceilings: [u64; 4],
    reserve_ms: u64,
) -> Registry {
    Registry::from_lookup(|k| env_at(hosts, ports, ceilings, reserve_ms).get(k).cloned())
        .expect("the test registry is valid")
}

/// The environment [`registry_at`] reads: every provider's
/// `PROVIDER_<N>_WANTS_EMBEDDING` is `0`, and no `EMBED_*` is set.
pub fn env_at(
    hosts: [&str; 4],
    ports: [u16; 4],
    ceilings: [u64; 4],
    reserve_ms: u64,
) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = HashMap::new();
    env.insert("RECALL_PROVIDERS".into(), "memory,wiki".into());
    env.insert("RECALL_PROVIDER_LIMIT".into(), "50".into());
    env.insert(
        "RECALL_RANK_RESERVE_MILLISECONDS".into(),
        reserve_ms.to_string(),
    );
    let prefixes = ["PROVIDER_MEMORY", "PROVIDER_WIKI", "RANK", "TAG"];
    for (((prefix, port), ceiling), host) in prefixes.iter().zip(ports).zip(ceilings).zip(hosts) {
        env.insert(format!("{prefix}_HOST"), host.to_string());
        env.insert(format!("{prefix}_PORT"), port.to_string());
        env.insert(
            format!("{prefix}_REQUEST_TIMEOUT_SECONDS"),
            ceiling.to_string(),
        );
        env.insert(format!("{prefix}_TLS_ENABLED"), "0".into());
    }
    env.insert("PROVIDER_MEMORY_WANTS_EMBEDDING".into(), "0".into());
    env.insert("PROVIDER_WIKI_WANTS_EMBEDDING".into(), "0".into());
    env
}

/// [`env_at`] with `memory` and `wiki` wanting an embedding as `wants` says,
/// and `embed` on `embed_port` (cleartext, ceiling 15 s).
pub fn embedding_env(
    ports: [u16; 4],
    wants: [bool; 2],
    embed_port: u16,
) -> HashMap<String, String> {
    let mut env = env_at(["127.0.0.1"; 4], ports, CEILINGS, 0);
    for (name, wanted) in ["MEMORY", "WIKI"].iter().zip(wants) {
        env.insert(
            format!("PROVIDER_{name}_WANTS_EMBEDDING"),
            if wanted { "1" } else { "0" }.into(),
        );
    }
    env.insert("EMBED_HOST".into(), "127.0.0.1".into());
    env.insert("EMBED_PORT".into(), embed_port.to_string());
    env.insert("EMBED_REQUEST_TIMEOUT_SECONDS".into(), "15".into());
    env.insert("EMBED_TLS_ENABLED".into(), "0".into());
    env
}

/// Start the four stubs and `recall`, with `reserve_ms` as the rank reserve.
pub async fn world(reserve_ms: u64) -> World {
    world_with(reserve_ms, CEILINGS, None).await
}

/// [`world`] with each upstream's ceiling (seconds), and optionally `wiki`
/// registered at `wiki_at` (host, port) instead of its stub (which is then not
/// served).
pub async fn world_with(
    reserve_ms: u64,
    ceilings: [u64; 4],
    wiki_at: Option<(&str, u16)>,
) -> World {
    build(reserve_ms, ceilings, wiki_at, None).await
}

/// [`world`] with no rank reserve, `memory` and `wiki` wanting an embedding as
/// `wants` says, and `embed` served by `EmbedStub` (R4).
pub async fn world_embedding(wants: [bool; 2]) -> World {
    build(0, CEILINGS, None, Some(wants)).await
}

async fn build(
    reserve_ms: u64,
    ceilings: [u64; 4],
    wiki_at: Option<(&str, u16)>,
    wants: Option<[bool; 2]>,
) -> World {
    let memory = ProviderStub::new("memory");
    let embed = EmbedStub::new();
    let wiki = ProviderStub::new("wiki");
    let rank = Arc::new(RankStub {
        probe: Probe::new(),
        answer: Mutex::new(RankAnswer {
            result: Ok(HashMap::new()),
            delay: Duration::ZERO,
        }),
    });
    let tag = Arc::new(TagStub {
        expand: Probe::new(),
        batch: Probe::new(),
        expansion: Mutex::new(None),
        raw: Mutex::new(None),
        batch_fails: Mutex::new(None),
        expand_delay: Mutex::new(Duration::ZERO),
        batch_delay: Mutex::new(Duration::ZERO),
    });
    let wiki_host = wiki_at.map_or("127.0.0.1", |(host, _)| host);
    let wiki_port = match wiki_at {
        Some((_, port)) => port,
        None => {
            serve(
                Server::builder()
                    .add_service(RetrievalProviderServiceServer::new(Svc(wiki.clone()))),
            )
            .await
        }
    };
    let ports = [
        serve(
            Server::builder().add_service(RetrievalProviderServiceServer::new(Svc(memory.clone()))),
        )
        .await,
        wiki_port,
        serve(Server::builder().add_service(RankServiceServer::new(Svc(rank.clone())))).await,
        serve(Server::builder().add_service(TagServiceServer::new(Svc(tag.clone())))).await,
    ];
    let registry = match wants {
        None => registry_at(
            ["127.0.0.1", wiki_host, "127.0.0.1", "127.0.0.1"],
            ports,
            ceilings,
            reserve_ms,
        ),
        Some(wants) => {
            let embed_port =
                serve(Server::builder().add_service(EmbedServiceServer::new(Svc(embed.clone()))))
                    .await;
            let env = embedding_env(ports, wants, embed_port);
            Registry::from_lookup(|k| env.get(k).cloned()).expect("the test registry is valid")
        }
    };
    let upstreams = connect_all(&registry).await.unwrap();
    let client = recall_client(upstreams.clone()).await;
    World {
        memory,
        wiki,
        rank,
        tag,
        embed,
        upstreams,
        client,
    }
}

/// Serve `recall` over `upstreams` on a fresh port and connect a client to it.
pub async fn recall_client(upstreams: Upstreams) -> RecallServiceClient<Channel> {
    let routes = yadgar_recall::service::routes(upstreams).await;
    let port = serve(Server::builder().add_routes(routes)).await;
    RecallServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap()
}

/// The service in-process, for the telemetry case.
pub fn in_process(upstreams: Upstreams) -> Recall {
    Recall::new(upstreams)
}

/// Scope `S1`: user `u1`, project `acme/a`.
pub fn s1() -> Scope {
    Scope {
        user_id: "u1".into(),
        project_id: "acme/a".into(),
        request_id: "req-1".into(),
        ..Default::default()
    }
}

/// `Recall(S1, query, limit)`.
pub fn ask(query: &str, limit: i32) -> RecallRequest {
    RecallRequest {
        scope: Some(s1()),
        query: query.to_string(),
        limit,
        ..Default::default()
    }
}

/// `request` with an incoming `grpc-timeout` of `timeout`.
pub fn within<T>(request: T, timeout: Duration) -> Request<T> {
    let mut request = Request::new(request);
    request.set_timeout(timeout);
    request
}

/// Let a dropped handler's guard run before a case counts cancellations.
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// The URNs of the hits, in order.
pub fn urns(hits: &[yadgar_recall::pb::yadgar::recall::v1::Hit]) -> Vec<&str> {
    hits.iter().map(|h| h.urn.as_str()).collect()
}
