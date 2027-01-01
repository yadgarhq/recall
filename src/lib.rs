//! `recall` — one retrieval entry point. It fans a query out to the providers
//! its chart registers (ADR-1660), reranks the union through `rank`, and
//! resolves tags through `tag` (ADR-1799). R2 built the skeleton, the
//! registry and the lazy dials; R3 serves `Recall` ([`service`]).
//!
//! **It holds no store, and that absence is the design (D4).** There is no sqlx
//! and no `yadgar-store` in this crate's dependency tree, and recall has no -db
//! twin (ADR-1652): it reads only what its providers answer.

#![forbid(unsafe_code)]

pub mod fanout;
pub mod merge;
pub mod registry;
pub mod rotate;
pub mod serve;
pub mod service;
pub mod tags;
pub mod upstream;

/// The generated `yadgar/common/v1`, `yadgar/tag/v1`, `yadgar/tagapi/v1`,
/// `yadgar/recall/v1`, `yadgar/rank/v1` and `yadgar/embed/v1` code (build.rs). The module tree mirrors the proto
/// packages, because generated code names its imports by package path.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod tag {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tag.v1");
            }
        }
        pub mod tagapi {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tagapi.v1");
            }
        }
        pub mod recall {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.recall.v1");
            }
        }
        pub mod rank {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.rank.v1");
            }
        }
        pub mod embed {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.embed.v1");
            }
        }
    }
}
