//! Wiring, and one decision worth naming: this service does NOT wait for its
//! providers, `rank` or `tag` to be reachable before reporting ready.
//!
//! **THE DIALS ARE LAZY (ADR-0532).** Each upstream's name is seeded into the
//! balancer and dialled until an address answers; `connect` returns a channel
//! at once, and the failure moves to the request. Blocking this service's
//! startup on an upstream would turn one module's slow boot into a cascading
//! outage, and under D68 a pod stuck in startup is one the autoscaler cannot
//! help. R3 answers a call whose providers are all down with UNAVAILABLE and
//! a call whose `rank` is down with `reranked = false` (ADR-1662); before R3,
//! `Recall` answers UNIMPLEMENTED and the health service answers SERVING.
//!
//! **WHAT IT COSTS, stated rather than left to be found.** The readiness probe
//! is a `tcpSocket` on the gRPC port, so this pod reports Ready as soon as it is
//! listening, whether or not any provider is up. The probe is deliberately NOT
//! changed to gate on an upstream: D69's boot-failure rule is about a
//! capability of an engine the module OWNS, and recall owns none. A readiness
//! built on asking a provider whether it is up is inference by proxy, which
//! D69's first rule refuses by name.
//!
//! **The discriminator that generalises is whether a RESTART could change the
//! outcome.** A CA bundle that is unreadable, a client certificate that is not
//! mounted, a host that is not a URI authority: a permanent gap, identical after
//! a restart, so fail boot. An upstream that has not appeared yet: transient,
//! and a restart only costs backoff, so dial lazily and fail the request.
//!
//! What makes the absent state visible instead is `yadgar_dial`'s refresh loop,
//! which logs at ERROR on every tick while a host has NEVER resolved —
//! distinctly from the warning a blip gets. **That line reaches `kubectl logs`
//! and nothing else today**: `dial` exports no metric for the never-resolved
//! state, no chart here ships a `PrometheusRule`, and nothing shipping logs off
//! the node. So the signal exists and is not yet alertable, which is the part of
//! the crash loop this change genuinely removes.
//!
//! **The TRANSPORT is a different rule again, in BOTH directions, and it fails
//! boot.** A CA bundle or a serving certificate that is missing, undecodable or
//! mismatched is a deployment mistake rather than an outage, so D69's rule
//! applies and the process refuses to start — the same treatment
//! `YADGAR_MAX_REPLICAS` and `YADGAR_RATE_LIMITS` already get in the gateway.
//! Dialling or listening in cleartext instead is the silent downgrade this whole
//! change exists to remove, so there is no path here that does it.

use yadgar_recall::registry::Registry;
use yadgar_recall::rotate;
use yadgar_recall::serve;
use yadgar_recall::upstream;

/// Boot steps that would not fit here: see the module's own note on why a
/// binary-only module rather than more of this file.
mod boot;

/// One configuration knob, read from its ONE source, with no compiled-in
/// default behind it (ADR-0569).
///
/// This replaced `env_or(key, default)`, and the deletion is the point rather
/// than the rename: while the helper took a `default` argument, every knob in
/// this binary had somewhere for a fallback to live, and a fallback is invisible
/// at the point of use, survives an upgrade unnoticed, and makes the effective
/// setting depend on which layer a reader happens to inspect.
///
/// AN EMPTY VALUE REFUSES TOO, and with its own message. A set-but-empty
/// variable and an absent one collapsing into a single branch is a defect this
/// estate found three separate times in one week: Helm renders an unset value as
/// `""`, so the empty case is what a nulled chart value actually produces, and it
/// is the one an operator is most likely to hit. This repository has no
/// exception to the rule: every knob `recall` reads is required, and none of them
/// treats an empty value as a declared state.
fn env_required(key: &str) -> Result<String, String> {
    match std::env::var(key) {
        Ok(value) if !value.is_empty() => Ok(value),
        Ok(_) => Err(format!(
            "{key} is set but EMPTY. It has no compiled-in default (ADR-0569), so there is \
             nothing to fall back to. The chart renders it; a values override that nulls it \
             produces exactly this."
        )),
        Err(_) => Err(format!(
            "{key} is NOT SET. It has no compiled-in default (ADR-0569): this process reads \
             it from the environment alone and refuses to start rather than invent a value. \
             The chart renders it."
        )),
    }
}

/// An upstream's boot refusal — and the listener's — flattened through the
/// estate's one error-chain walker (ledger 733, ledger 740, ADR-0591) instead
/// of a second copy.
///
/// **THE LISTENER'S TWO SITES TAKE IT TOO (B-U5, ADR-0591).** The lifted
/// `ServeTlsError::Unusable` keeps tonic's error as its `#[source]` rather than
/// flattening it into its own sentence, so a bare `to_string()` on
/// `serve::builder` would print only "the serving identity … is unusable" and
/// drop the reason; `serve::from_env` goes through the same walk so every
/// listener refusal renders one way. `UpstreamTls` and `rotate::Configuration`
/// already return a complete sentence.
/// `upstream::connect` is the first: it returns `yadgar_dial::BalanceError`,
/// and `BalanceError::Tls` wraps a `tonic::transport::Error` whose entire
/// `Display` is the two words `transport error` — measured, this is the one
/// place in this file where the head of the chain is a dead end and the reason
/// sits one `source()` hop below it. `gateway#44` measured the same signature
/// at its own two call sites and took the walk there for the identical reason;
/// this is the same class, ledger 740, reaching the two repositories `gateway`
/// does not dial.
///
/// **NOT A SECOND FLATTENER.** The body is a call to
/// `yadgar_telemetry::diagnose::chain` and nothing else. It exists as a named
/// function only because `main` is a binary target: every `map_err` closure
/// inside it is unreachable from a test, so routing this one call through a
/// seam is what gives the property somewhere to be asserted. Reverting this
/// body to `error.to_string()` turns
/// `a_refusal_carries_the_layer_below_transport_error` red.
///
/// **THE DUPLICATION `gateway#44` ACCEPTED APPLIES HERE UNCHANGED.**
/// `BalanceError` has ten variants, six of which carry `#[source]` — and all
/// six also interpolate `{source}` into their own `#[error]` string, `Tls`
/// included. So the walk appends a duplicate tail on every one of them: a CA
/// bundle that cannot be read renders `... (os error 2). TLS was requested \
/// ...: No such file or directory (os error 2)`. That is a known defect
/// (ledger 737, tracked in `yadgar-dial`, not fixed here) and is accepted as
/// the cost of reaching the one layer this file would otherwise lose.
fn refusal(error: &dyn std::error::Error) -> String {
    yadgar_telemetry::diagnose::chain(error)
}

/// The process entry point: run the service, and print a refusal as its SENTENCE.
///
/// **NOT `main() -> Result`** (ledger 1258). Rust prints a `main` that returns
/// `Err` with DEBUG, so even a refusal already converted to its sentence
/// arrived quoted and escaped — `Error: "LISTEN_TLS_ENABLED is set but …"` —
/// and a typed error that skipped the conversion arrived as its variant name.
/// ADR-0569 asks a refusal to name the knob and where it is set; an operator
/// reading a crash loop must get that as plain text. `tests/boot_message.rs`
/// runs the binary and holds it. Shape and wording follow `iam-db`'s `main`.
///
/// The exit status is unchanged: an `Err` from `main` exits 1, and so does
/// `ExitCode::FAILURE`. A drain — after SIGTERM or after a rotation — still
/// returns `Ok(())` and exits 0, which `tests/exit_chain.rs` holds (ledger 748).
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    boot::install_logging();

    // FIRST, before a socket of any kind is opened. The identity this service
    // presents is read and CHECKED here — the PEM decoded, the certificate
    // matched against its key — so a deployment that asked for TLS and got the
    // mount wrong exits now rather than after something is already listening.
    //
    // `serve::builder` is the only server construction in this binary, which is
    // structural rather than tidy: the downgrade this car removes is a listener
    // that opens in cleartext because TLS configuration failed, and with one
    // construction site there is nowhere else to write it.
    //
    // The client CA is read and parsed here too when `LISTEN_TLS_CLIENT_AUTH`
    // verifies (B-U5), so an empty or non-PEM bundle refuses now, naming it.
    let tls = serve::from_env().map_err(|e| refusal(&e))?;
    // ADR-1006: the four `LISTEN_*` protocol limits, required with no default.
    let limits = serve::limits_from_env().map_err(|e| refusal(&e))?;
    let server = serve::builder(tls.as_ref(), &limits).map_err(|e| refusal(&e))?;

    // THE REGISTRY AND EVERY UPSTREAM KNOB (ADR-1660, R2), read in one pass
    // before anything is dialled: `RECALL_PROVIDERS`, each provider's
    // `PROVIDER_<N>_*`, `RANK_*`, `TAG_*`, `RECALL_PROVIDER_LIMIT` and
    // `RECALL_RANK_RESERVE_MILLISECONDS`. Each is required with no compiled-in
    // default (ADR-0569), and a refusal names the variable. The transports are
    // part of it: `<PREFIX>_TLS_ENABLED` is exactly "1" or "0" (ADR-0845).
    let registry = Registry::from_env()?;

    // STEP 2A OF THE ROTATION-KNOB CUT-OVER (ADR-0569, ADR-0570). The document
    // `yadgarhq/config` renders into the `shared` ConfigMap, mounted at
    // `/etc/yadgar/config/shared/shared.yaml`. There is no compiled-in default
    // behind it: an absent, empty, or half-written document refuses the boot
    // and names the file.
    let config = rotate::Configuration::mounted();

    // THE WATCH SET, ASSEMBLED FROM THE RESOLVED CONFIGURATION AND BEFORE THE
    // DIALS (ADR-0523): the listener, every upstream's CA bundle and client
    // identity, and the mounted document. The baseline is the bytes each file
    // held when this process read them. `tests/assembly.rs` calls the same
    // function.
    let upstream_tls = registry.tls();
    let watch_inputs = rotate::watch_set(tls.as_ref(), &upstream_tls, &config);

    // READ FROM THE SAME DOCUMENT THE WATCH SET JUST JOINED, whether or not any
    // TLS is configured.
    let schedule = config.schedule().map_err(|e| e.to_string())?;

    // LAZY DIALS (ADR-0532). A provider, rank or tag that is not up does not
    // stop boot; a call to it fails instead. Only a transport that cannot be
    // BUILT refuses here, through `refusal` for the reason given on it.
    let upstreams = upstream::connect_all(&registry)
        .await
        .map_err(|e| refusal(&e))?;
    tracing::info!(
        providers = %registry.names().join(","),
        provider_limit = registry.provider_limit,
        rank_reserve_ms = registry.rank_reserve.as_millis() as u64,
        reresolve_secs = yadgar_dial::reresolve_interval().as_secs(),
        "dialled the providers, rank and tag"
    );

    boot::serve_until_drained(server, tls, upstreams, watch_inputs, schedule).await
}

#[cfg(test)]
mod tests {
    use super::{env_required, refusal};

    // Each test owns a UNIQUE key. `std::env` is process-global and `cargo test`
    // runs these on threads of one process, so tests sharing a variable name
    // would pass or fail depending on scheduling.

    /// The case a naive test omits, and the only one that proves the value is
    /// USED. A test that merely asserts "boot succeeds" passes just as happily
    /// with a compiled-in default still in place behind the read.
    #[test]
    fn a_set_value_is_returned_verbatim() {
        std::env::set_var("YADGAR_TEST_REQUIRED_PRESENT", "0.0.0.0:8080");
        assert_eq!(
            env_required("YADGAR_TEST_REQUIRED_PRESENT").as_deref(),
            Ok("0.0.0.0:8080")
        );
    }

    #[test]
    fn an_absent_knob_refuses_and_names_itself() {
        std::env::remove_var("YADGAR_TEST_REQUIRED_ABSENT");
        let err = env_required("YADGAR_TEST_REQUIRED_ABSENT").unwrap_err();
        assert!(
            err.contains("YADGAR_TEST_REQUIRED_ABSENT"),
            "the refusal must name the knob, got: {err}"
        );
        assert!(err.contains("NOT SET"), "got: {err}");
    }

    /// **THE CASE THAT DISCRIMINATES.** Helm renders an unset value as `""`, so
    /// a nulled chart value arrives here as set-but-empty rather than as absent.
    /// An implementation that collapses the two into one branch is the defect
    /// this estate found three separate times in one week, so the messages are
    /// asserted to DIFFER rather than merely to exist.
    #[test]
    fn an_empty_knob_refuses_with_its_own_message() {
        std::env::set_var("YADGAR_TEST_REQUIRED_EMPTY", "");
        std::env::remove_var("YADGAR_TEST_REQUIRED_EMPTY_ABSENT");
        let empty = env_required("YADGAR_TEST_REQUIRED_EMPTY").unwrap_err();
        let absent = env_required("YADGAR_TEST_REQUIRED_EMPTY_ABSENT").unwrap_err();
        assert!(empty.contains("set but EMPTY"), "got: {empty}");
        assert!(
            empty.replace("YADGAR_TEST_REQUIRED_EMPTY", "K")
                != absent.replace("YADGAR_TEST_REQUIRED_EMPTY_ABSENT", "K"),
            "empty and absent must not share one message"
        );
    }

    /// THE ONE THING LEDGER 733/740 IS ABOUT, against the REAL error rather
    /// than a fixture that could be shaped to pass.
    ///
    /// `tonic::transport::Error`'s whole `Display` is the two words `transport
    /// error`, and `BalanceError::Tls` interpolates exactly that — so the
    /// sentence `main` used to print for an unusable transport was `TLS could
    /// not be configured: transport error`, which names no file, no key and no
    /// reason. What went wrong sits one layer BELOW tonic's error and is
    /// reachable only by walking `source()`.
    ///
    /// **BOTH RENDERINGS ARE ASSERTED, and the negative one is the point.** A
    /// test that only checked `refusal` contains the reason would pass against
    /// a `to_string()` that happened to carry it; asserting that `to_string()`
    /// does NOT is what shows the layer is genuinely lost, which is the
    /// finding rather than a matched absence.
    ///
    /// MUTATION: replace `refusal`'s body with `error.to_string()` and this
    /// fails.
    ///
    /// The error is produced by `yadgar_recall::upstream::connect` — the same
    /// call `main` makes — given a bundle that is a real authority and a
    /// verification domain `rustls::ServerName` refuses. No dial is involved:
    /// the domain is rejected while `yadgar_dial::connect_tls` builds the
    /// tonic endpoint, before anything is resolved.
    #[tokio::test]
    async fn a_refusal_carries_the_layer_below_transport_error() {
        let ca = MintedCa::new();
        let tls = upstream_tls(ca.path(), "not a server name");

        let error = yadgar_recall::upstream::connect(
            "memory",
            50052,
            Some(&tls),
            std::time::Duration::from_secs(30),
        )
        .await
        .expect_err("a domain rustls cannot parse must refuse before any dial");

        assert!(
            refusal(&error).contains("invalid dns name"),
            "the refusal must carry the layer below tonic's `transport error`; got: {:?}",
            refusal(&error)
        );
        assert!(
            !error.to_string().contains("invalid dns name"),
            "if the head already carried the reason there would be nothing to walk \
             for, and this test would be certifying itself; got: {:?}",
            error.to_string()
        );
    }

    /// `UpstreamTls` assembled the way a DEPLOYMENT assembles it — through
    /// `from_lookup` over the `PROVIDER_MEMORY_TLS_*` names — rather than by hand, so
    /// the test cannot configure a shape `main` could never produce.
    fn upstream_tls(
        ca_file: &std::path::Path,
        domain: &str,
    ) -> yadgar_recall::upstream::UpstreamTls {
        let vars = [
            ("PROVIDER_MEMORY_TLS_ENABLED".to_string(), "1".to_string()),
            (
                "PROVIDER_MEMORY_TLS_CA_FILE".to_string(),
                ca_file.display().to_string(),
            ),
            ("PROVIDER_MEMORY_TLS_DOMAIN".to_string(), domain.to_string()),
        ];
        yadgar_recall::upstream::UpstreamTls::from_lookup("PROVIDER_MEMORY", |key| {
            vars.iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.to_string())
        })
        .expect("a flag, a bundle and a domain are a valid configuration")
        .expect("the flag is set, so TLS is on")
    }

    /// A CA bundle that is a REAL authority, minted per run and deleted after.
    ///
    /// It has to be real: an empty or unparsable bundle is refused by
    /// `TlsOptions::prepare` BEFORE the endpoint is built, so it would produce
    /// `CaEmpty` and never reach the variant under test. Minted rather than
    /// checked in, for the reason every other rig in this repository gives — a
    /// fixture key in the repository is a secret in the repository.
    ///
    /// The name carries a COUNTER as well as the pid: `cargo test` runs these
    /// on threads of one process, and a clock is a timestamp rather than a
    /// nonce (ledger 706, 710, 729).
    struct MintedCa(std::path::PathBuf);

    impl MintedCa {
        fn new() -> Self {
            use rcgen::{
                BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair,
                KeyUsagePurpose,
            };
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

            let key = KeyPair::generate().expect("a key pair");
            let mut params = CertificateParams::new(Vec::<String>::new()).expect("parameters");
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            params.distinguished_name.push(
                DnType::CommonName,
                "yadgar-recall boot-refusal test authority",
            );
            let ca = CertifiedIssuer::self_signed(params, key).expect("a self-signed authority");

            let path = std::env::temp_dir().join(format!(
                "yadgar-recall-refusal-{}-{}.pem",
                std::process::id(),
                SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::write(&path, ca.pem()).expect("the bundle must be written");
            Self(path)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for MintedCa {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}
