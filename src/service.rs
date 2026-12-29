//! The gRPC surface recall serves: `RecallService` and `grpc.health.v1`.
//!
//! **`Recall` ANSWERS UNIMPLEMENTED UNTIL R3.** R2 builds the skeleton, the
//! registry and the lazy dials; the fan-out, the rerank and the degrade logic
//! are R3's. The service already holds every upstream channel, so R3 changes
//! the handler and nothing around it.
//!
//! **THE HEALTH SERVICE ANSWERS `SERVING` FOR recall WHETHER OR NOT ANY
//! UPSTREAM IS UP** (ADR-0532, plan § R2). A provider that is down degrades a
//! call; it does not make recall unhealthy. The `UNAVAILABLE` answer for a call
//! whose every provider failed is R3's, on `Recall` itself.

use tonic::service::Routes;
use tonic::{Request, Response, Status};
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::recall::v1::recall_service_server::{RecallService, RecallServiceServer};
use crate::pb::yadgar::recall::v1::{RecallRequest, RecallResponse};
use crate::upstream::Upstreams;

/// The `service` label on this module's call records (D67).
pub const SERVICE: &str = "recall";

/// The message an UNIMPLEMENTED `Recall` carries.
pub const NOT_YET: &str = "Recall is not served yet: stage R3 adds the fan-out, the rerank \
     and the degrade logic. This process has read its provider registry and dialled its \
     upstreams (R2)";

/// The `RecallService` implementation. Holds the upstream channels.
#[derive(Debug, Clone)]
pub struct Recall {
    upstreams: Upstreams,
}

impl Recall {
    pub fn new(upstreams: Upstreams) -> Self {
        Self { upstreams }
    }

    /// The channels R3 calls through.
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

#[tonic::async_trait]
impl RecallService for Recall {
    async fn recall(
        &self,
        request: Request<RecallRequest>,
    ) -> Result<Response<RecallResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(SERVICE, "Recall", Kind::Read, tel_scope(req.scope.as_ref()));
        call.run(
            async { Err(Status::unimplemented(NOT_YET)) },
            |_: &Response<RecallResponse>| Outcome::default(),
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
