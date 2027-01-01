//! Generates `yadgar/recall/v1`, `yadgar/rank/v1`, `yadgar/tag/v1`,
//! `yadgar/tagapi/v1`, `yadgar/embed/v1` and the `yadgar/common/v1` Scope they
//! carry from the vendored `proto/` (D70). The same shape as yadgarhq/rank's build script.
//! Both halves are built: recall serves `RecallService` and is a client of
//! every provider's `RetrievalProviderService`, of `RankService`, of tag's
//! `TagService` (`tagapi/v1`) and, from R4, of `EmbedService` (ADR-1664).

use std::path::Path;

/// Where protoc finds the well-known types, for a protoc that does not bundle
/// them. `PROTOC_INCLUDE` wins; the Debian package path is the fallback the
/// shared build image carries.
fn well_known_include() -> Option<String> {
    if let Ok(dir) = std::env::var("PROTOC_INCLUDE") {
        return Some(dir);
    }
    Path::new("/usr/include/google/protobuf/timestamp.proto")
        .exists()
        .then(|| "/usr/include".to_string())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    println!("cargo:rerun-if-env-changed=PROTOC_INCLUDE");

    let mut includes = vec!["proto".to_string()];
    includes.extend(well_known_include());
    let includes: Vec<&str> = includes.iter().map(String::as_str).collect();

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "proto/yadgar/common/v1/common.proto",
                "proto/yadgar/tag/v1/tag.proto",
                "proto/yadgar/tagapi/v1/tagapi.proto",
                "proto/yadgar/recall/v1/recall.proto",
                "proto/yadgar/rank/v1/rank.proto",
                "proto/yadgar/embed/v1/embed.proto",
            ],
            &includes[..],
        )?;
    Ok(())
}
