//! The two tag hops (ADR-1799): step 2a resolves `require_tags` ONCE with
//! `ExpandTags`, and step 6a maps the hits' tag ids to rows ONCE with
//! `BatchGetTags`. Providers make no tag call.
//!
//! **THE FILTER FAILS CLOSED, THE NAMES FAIL OPEN.** A dropped filter would
//! return records the caller did not ask for, so an `ExpandTags` outage is
//! `UNAVAILABLE` and no provider is called (RULED by ADR-1800). An `ExpandTags`
//! cut at `recall`'s own deadline-derived bound is `DEADLINE_EXCEEDED` instead,
//! as step 7 answers for providers (#1398, decided under ADR-1804, option
//! (b)); tag answering `DEADLINE_EXCEEDED` by itself is still an outage. An
//! answer with fewer expansions than distinct names would drop a filter, so it
//! is an outage too. The names are
//! decoration on an answer that is already right, so a `BatchGetTags` failure
//! leaves the answer OK, with the ids, no rows and a warning.

use std::time::Duration;

use tonic::{Code, Request, Status};
use yadgar_dial::Deadline;

use crate::fanout::{bounded, Failure};
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::recall::v1::Hit;
use crate::pb::yadgar::tag::v1::{Tag, TagIdSet};
use crate::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use crate::pb::yadgar::tagapi::v1::{BatchGetTagsRequest, ExpandTagsRequest};
use crate::upstream::Dialled;

/// The prefix of the warning a failed `BatchGetTags` leaves (ADR-1799).
pub const TAG_NAMES_UNAVAILABLE: &str = "TAG_NAMES_UNAVAILABLE";

/// What `require_tags` resolved to.
#[derive(Debug, PartialEq)]
pub enum Filter {
    /// No `require_tags`: no tag call was made, and none is sent.
    None,
    /// One alias-expanded id set per name, for `require_tag_sets`.
    Sets(Vec<TagIdSet>),
    /// A name `tag` does not know: no record can hold it, so nothing matches.
    MatchesNothing,
}

/// Step 2a: expand `names` with one `ExpandTags`.
///
/// # Errors
///
/// `INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` from `tag` pass through with
/// their message (D-R1a). A call cut at `recall`'s own bound, or with no time
/// left to send it, is `DEADLINE_EXCEEDED` (#1398). Anything else, tag's own
/// `DEADLINE_EXCEEDED` included, and an answer that misses a name, is a tag
/// outage: `UNAVAILABLE`.
pub async fn expand(
    tag: &Dialled,
    deadline: &Deadline,
    scope: &Scope,
    names: &[String],
) -> Result<Filter, Status> {
    if names.is_empty() {
        return Ok(Filter::None);
    }
    let mut client = TagServiceClient::new(tag.channel().clone());
    let request = Request::new(ExpandTagsRequest {
        scope: Some(scope.clone()),
        tags: names.to_vec(),
    });
    let response = bounded(deadline, tag.request_timeout(), request, |r| {
        client.expand_tags(r)
    })
    .await
    .map_err(refusal)?;
    let distinct = distinct_names(names);
    if response.expansions.len() != distinct {
        return Err(Status::unavailable(format!(
            "tag answered {} expansions for {distinct} distinct require_tags; recall filters \
             nothing rather than drop a filter, so no provider was called (ADR-1800)",
            response.expansions.len()
        )));
    }
    let sets: Vec<TagIdSet> = response
        .expansions
        .into_iter()
        .map(|e| e.ids.unwrap_or_default())
        .collect();
    if sets.is_empty() || sets.iter().any(|s| s.ids.is_empty()) {
        return Ok(Filter::MatchesNothing);
    }
    Ok(Filter::Sets(sets))
}

/// How many expansions `tag` answers for `names`: one per distinct name after
/// its normalisation (trim, lowercase; `tag/v1` `TagExpansion.name`). NFC is
/// not applied here: a name it would change is not ASCII, and tag refuses a
/// name outside `[a-z0-9.:-]` with `INVALID_ARGUMENT` before it answers.
fn distinct_names(names: &[String]) -> usize {
    let normalised: std::collections::HashSet<String> =
        names.iter().map(|n| n.trim().to_lowercase()).collect();
    normalised.len()
}

/// The status a failed `ExpandTags` becomes.
fn refusal(failure: Failure) -> Status {
    match failure {
        Failure::Bound => Status::deadline_exceeded(format!(
            "tag ExpandTags {}; no provider was called (#1398)",
            Failure::Bound.describe()
        )),
        Failure::Status(status)
            if matches!(
                status.code(),
                Code::InvalidArgument | Code::ResourceExhausted
            ) =>
        {
            Status::new(status.code(), status.message())
        }
        other => Status::unavailable(format!(
            "tag could not expand require_tags ({}); recall filters nothing rather than \
             drop the filter, so no provider was called (ADR-1799, ADR-1800)",
            other.describe()
        )),
    }
}

/// Step 6a: the rows for the distinct tag ids of `hits`, from one
/// `BatchGetTags`, and the warnings. Hits with no tags make no call.
pub async fn names(
    tag: &Dialled,
    deadline: &Deadline,
    scope: &Scope,
    hits: &[Hit],
) -> (Vec<Tag>, Vec<String>) {
    let mut ids: Vec<String> = Vec::new();
    for id in hits.iter().flat_map(|h| &h.tags) {
        if !ids.contains(id) {
            ids.push(id.clone());
        }
    }
    if ids.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let mut client = TagServiceClient::new(tag.channel().clone());
    let request = Request::new(BatchGetTagsRequest {
        scope: Some(scope.clone()),
        ids,
    });
    let ceiling: Duration = tag.request_timeout();
    match bounded(deadline, ceiling, request, |r| client.batch_get_tags(r)).await {
        Ok(response) => (response.tags, Vec::new()),
        Err(failure) => {
            tracing::warn!(reason = %failure.describe(), "tag names unavailable; answering with ids");
            (
                Vec::new(),
                vec![format!("{TAG_NAMES_UNAVAILABLE}: {}", failure.code_name())],
            )
        }
    }
}
