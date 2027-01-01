# recall

`recall` is the read pipeline's single retrieval entry point
(`plans/the-recall-module.md` in [`yadgarhq/docs`](https://github.com/yadgarhq/docs)).
A `Recall` call fans out to every provider the chart registers, merges the
candidates, reranks them through `rank`, and resolves tag names through `tag`.

Stage R2 built the skeleton: boot, serving TLS, the provider registry read
from chart values (ADR-1660), and lazy dials to every provider, `rank` and
`tag`. Stage R3 serves `Recall`: it resolves `require_tags`
once with tag `ExpandTags`, fans out under the caller's deadline less the rank
reserve (ADR-1663), merges by URN, cuts snippets to 1,024 bytes (ADR-1665),
reranks through `rank`, degrades loudly when `rank` or a provider fails
(ADR-1662), and maps the hits' tag ids once with `BatchGetTags` (ADR-1799).
**Stage R4 (this release) adds the query embedding (ADR-1664):** when a
provider the request asks is registered with `wantsEmbedding`, recall calls
`embed` once with the query, under at most half of the fan-out's time, and
sends the vector and its checkpoint digest to those providers only. When
`embed` fails, they get an empty vector and search lexically. The gRPC health service (`grpc.health.v1`)
answers `SERVING`.

The repository was created from `yadgarhq/module-template` (ADR-1617).

## The provider registry is chart values

ADR-1660: recall reads its provider list from its Helm values. Adding or
removing a provider is a values PR plus a rollout. No runtime registration
protocol exists.

- `providerOrder` is the registration order, rendered as `RECALL_PROVIDERS`.
  It is a list, because a Helm `range` over a map is alphabetical. Each name
  matches `^[a-z][a-z0-9-]{0,31}$`.
- `providers.<name>` holds each provider's `host`, `port`,
  `requestTimeoutSeconds` and `tls`, rendered as `PROVIDER_<N>_*` (the name
  upper-cased, `-` mapped to `_`).
- The render refuses a name in `providerOrder` with no block, and a block
  whose name is not in `providerOrder`.
- `providerLimit` (1-50) is the per-provider candidate cap. The provider
  count times `providerLimit` may not pass 200, `rank`'s document cap: the
  render and the boot both refuse it.
- `rank.reserveMilliseconds` (0-10000, default 6570, ADR-1663) is the time
  kept back from the fan-out for `rank`.

Every variable is required with no compiled-in default (ADR-0569). A missing
or out-of-range one refuses the boot, naming the variable.

## It holds no store

There is no `sqlx` and no `yadgar-store` in this crate's dependency tree, and
recall has no -db twin (ADR-1652). It reads only what its providers answer.
`tests/assembly.rs` runs `cargo tree` and holds this.

## It does not wait for its upstreams

Every dial is lazy (ADR-0532): the name is seeded into the balancer and dialled
until an address answers, so a provider, `rank` or `tag` that is not up does not
stop the boot. A call fails or degrades instead, which is recoverable; a boot
that refuses is not. The readiness probe is a `tcpSocket` on the gRPC port, and
it is deliberately not gated on an upstream (D69).

A transport that cannot be BUILT is different: a CA bundle that is missing or
unusable, or half a client identity, refuses the boot naming the file. Nothing
falls back to cleartext.

The listener is bound BEFORE the `recall listening` line is logged, so a client
that connects on reading the line is not refused (write#14).

## SIGTERM, not SIGINT

Kubernetes ends a pod by sending **SIGTERM**, then waits out
`terminationGracePeriodSeconds` before SIGKILL. It never sends SIGINT. So
`yadgar_lifecycle::shutdown` listens for both, and it installs the handlers when
it is CALLED rather than when the future is first polled — a signal arriving in that
window would otherwise take SIGTERM's default disposition and kill the process
mid-request.

D23 sets the blast radius. Each caller holds ONE long-lived HTTP/2 connection, so
what a skipped drain loses is not a slice of traffic but everything that
connection was carrying.

**The drain is bounded now, because something other than a signal can start
one.** `rotate` ends the serve itself, and nothing outside the process bounds a
drain the process began: `terminationGracePeriodSeconds` never runs for a
self-exit, and tokio keeps its signal handler installed after the rotation arm
wins the `select!`, so a later SIGTERM is swallowed and only SIGKILL is left.
`yadgar_lifecycle::DRAIN_BUDGET` is 25s against the default 30s grace period; on
expiry the process logs an error and ends anyway. Its clock starts when shutdown
is REQUESTED, and the crate's `tests/drain.rs` is the regression that keeps a
budget measuring the server's whole life from coming back.

## A renewed certificate arrives by restart, not by reload

The certificate this service presents is read ONCE, when the listener is built,
and the client certificate it presents to each upstream is read ONCE, inside
the dial. `tonic 0.14` cannot swap a running server's TLS configuration, and nothing
re-reads a dialled channel's identity. cert-manager renews 30 days before expiry
and kubelet refreshes the mounted files — the chart mounts those Secrets as
DIRECTORIES rather than with `subPath` precisely so it does — but nothing would
make the process read them again (ADR-0523).

So `rotate` hashes the files `main` opened, one digest per file, as each is read:
the serving certificate, its key, the CA bundle each upstream is verified against,
and the client certificate and key this service presents to it (ADR-0516).
When one of them changes it logs which file, and the old and new leaf
fingerprint, waits out this pod's splay, drains, and returns. **A rotated
certificate is not an error, so the process exits 0.**

**The client certificate is the member of that set with the worst failure.**
ADR-0516 records that an expired CLIENT leaf STOPS a hop rather than weakening
it, so this service would keep serving and stop being able to reach its
upstreams. Both files are mounted as a directory and both are watched, in the same
change that mounted them.

**A hash, never a modification time.** Kubelet rotates a mounted Secret by
renaming a new `..data` symlink over the old one, so every path resolves to a new
inode with a fresh mtime on every resync, changed or not. An mtime check would
restart both replicas for nothing. `yadgar-lifecycle`'s `tests/rotation.rs`
performs that exact swap, including the case where the new generation holds
identical bytes.

**The splay is the only thing separating the replicas.** They see the refreshed
file inside the same kubelet sync window, and a PodDisruptionBudget constrains
eviction — it does not govern a process that exits on its own.

**And if the watcher dies you get the old behaviour, never worse.** An unreadable
file is not a changed one, and an empty watch set means no watch — which, unlike
`iam`, is exactly what a cleartext deployment of this service has.
`yadgar_tls_certificate_not_after_seconds` is the half that makes the failure
loud: one series per certificate this process loaded, told apart by a `kind`
label carrying `serving` or `client`.

**The watcher itself is `yadgar-lifecycle`'s now**, pinned by tag per ADR-0526.
`src/rotate.rs` was a near-byte-identical copy of `iam/src/rotate.rs`, with
`gateway` carrying a third, which is the state ADR-0523 asked to be ended before
it existed. What is left in this repository is `rotate::watch_set` — the one
expression naming what `recall` reads at boot — and the `Material`
implementations that say which files its listener and each upstream read.

**That function is the point of the lift, not the de-duplication.** The set used
to be two builder calls in `main.rs`, and no test here spawned the binary then: either
could be deleted and every test still passed. `main.rs` calls `watch_set` now and
`tests/assembly.rs` calls the same function, so that edit turns a test red.

## Installing

Install recall from the published OCI chart: `helm install recall oci://ghcr.io/yadgarhq/charts/recall --version <version>`. The release pins that chart to the image digest.

A checkout of `chart/` renders `image.tag: latest`, a moving tag. Use a checkout for development only.

## Local development

```bash
make proto     # refresh the vendored protos from PROTO_VERSION (D70)
cargo test     # the boot, the registry and the chart; they need no upstream
```

`protoc` must be on `PATH` — types are generated, never hand-written (D16).

## Configuration

<PREFIX> is `PROVIDER_<N>` for each provider, `RANK`, `TAG` or `EMBED`.
`EMBED_*` is read only while some `PROVIDER_<N>_WANTS_EMBEDDING` is `1`.

| variable                                                 | required? — and what the chart renders                               |                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RECALL_PROVIDERS`                                       | required — from `providerOrder`                                      | the provider names in registration order                                                                                                                                                                                                                                                          |
| `RECALL_PROVIDER_LIMIT`                                  | required — from `providerLimit`                                      | the per-provider candidate cap, 1..=50                                                                                                                                                                                                                                                            |
| `RECALL_RANK_RESERVE_MILLISECONDS`                       | required — from `rank.reserveMilliseconds`                           | the time kept for `rank`, 0..=10000 ms (ADR-1663)                                                                                                                                                                                                                                                 |
| `PROVIDER_<N>_WANTS_EMBEDDING`                           | required — from `providers.<n>.wantsEmbedding`                       | exactly `1` (gets the query vector, R4) or `0`                                                                                                                                                                                                                                                    |
| `<PREFIX>_HOST` / `<PREFIX>_PORT`                        | required — from the block's `host` / `port`                          | the upstream's headless Service                                                                                                                                                                                                                                                                   |
| `<PREFIX>_REQUEST_TIMEOUT_SECONDS`                       | required — from the block's `requestTimeoutSeconds`                  | the ceiling on one call, 14..=59 (dial's range)                                                                                                                                                                                                                                                   |
| `<PREFIX>_TLS_ENABLED`                                   | required, no default (ADR-0845) — from the block's `tls.enabled`     | exactly `1` (TLS) or `0` (cleartext)                                                                                                                                                                                                                                                              |
| `<PREFIX>_TLS_CA_FILE`                                   | with TLS on — from the block's `tls.caSecret`                        | PEM bundle the upstream is VERIFIED against                                                                                                                                                                                                                                                       |
| `<PREFIX>_TLS_DOMAIN`                                    | optional                                                             | only when the certificate names something other than `host`                                                                                                                                                                                                                                       |
| `<PREFIX>_TLS_CLIENT_CERT_FILE` / `_KEY_FILE`            | optional — from the block's `tls.clientCertSecret`                   | the identity this service PRESENTS — mutual TLS (ADR-0516). Both or neither                                                                                                                                                                                                                       |
| `LISTEN`                                                 | required — `0.0.0.0:50052`, matching the chart's `containerPort`     | the gRPC address this service binds                                                                                                                                                                                                                                                               |
| `METRICS_LISTEN`                                         | required — `0.0.0.0:9090`                                            | the Prometheus endpoint (D67)                                                                                                                                                                                                                                                                     |
| `LISTEN_MAX_CONCURRENT_STREAMS`                          | required, no default — from `server.limits.maxConcurrentStreams`     | HTTP/2 streams per connection (ADR-1006); 1..=10000                                                                                                                                                                                                                                               |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                         | required, no default — from `server.limits.keepaliveIntervalSeconds` | idle-connection PING interval, seconds (ADR-1006); 2..=3600                                                                                                                                                                                                                                       |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                          | required, no default — from `server.limits.keepaliveTimeoutSeconds`  | PING timeout, seconds (ADR-1006); 1..=600 and below the interval                                                                                                                                                                                                                                  |
| `LISTEN_MAX_HEADER_LIST_BYTES`                           | required, no default — from `server.limits.maxHeaderListBytes`       | largest HTTP/2 header list, bytes (ADR-1006); 1024..=1048576                                                                                                                                                                                                                                      |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                         | required, no default — from `server.limits.maxConnectionAgeSeconds`  | how long a connection lives before the server sends GOAWAY, in seconds (ADR-1006); 1..=86400. Read by `yadgar-lifecycle` from v0.4.0 on; older releases ignore it                                                                                                                                 |
| `RUST_LOG`                                               | the binary falls back to `info` (an argued ADR-0569 exception)       | a DEFAULT, not `from_default_env`'s silence                                                                                                                                                                                                                                                       |
| `LISTEN_TLS_ENABLED`                                     | required, no default (ADR-0845) — from `tls.enabled`                 | exactly `1` (TLS) or `0` (cleartext); absent or anything else refuses to boot                                                                                                                                                                                                                     |
| `LISTEN_TLS_CERT_FILE`                                   | unset                                                                | PEM certificate this service PRESENTS                                                                                                                                                                                                                                                             |
| `LISTEN_TLS_KEY_FILE`                                    | unset                                                                | its private key                                                                                                                                                                                                                                                                                   |
| `LISTEN_TLS_CLIENT_AUTH`                                 | required, no default (ADR-0854) — from `tls.clientAuth`              | exactly `off`, `optional` or `required`: whether a CALLER's certificate is verified. Absent or anything else refuses to boot; `optional`/`required` with `LISTEN_TLS_ENABLED=0` refuses too                                                                                                       |
| `LISTEN_TLS_CLIENT_CA_FILE`                              | required by `optional`/`required` — from `tls.clientCaSecret`        | PEM bundle a caller's certificate is VERIFIED against; read at boot and watched (ADR-0523). Ignored, with a warning, under `off`                                                                                                                                                                  |
| `TLS_ROTATION_POLL_SECS` / `TLS_ROTATION_SPLAY_MAX_SECS` | deleted (step 2b)                                                    | no longer an environment variable. This binary reads the rotation schedule from `yadgarhq/config`'s `shared.yaml` (`tlsRotation.pollSeconds` / `splayMaxSeconds`), mounted at `/etc/yadgar/config/shared/shared.yaml`. No compiled-in default: an absent or empty knob refuses to boot (ADR-0569) |

**Three directions, and the prefix says which.** `LISTEN_TLS_*` configures the
listener. `<PREFIX>_TLS_*` configures a dial, named for the upstream it reaches.
Within a dial, `_TLS_CA_FILE` is how this service VERIFIES the upstream and
`_TLS_CLIENT_*` is what it PRESENTS to it.

`RUST_LOG` is listed because the default is this binary's own, not the library's:
`EnvFilter::from_default_env()` with `RUST_LOG` unset enables NOTHING, and a
service nobody can observe is one D67 cannot measure either.
