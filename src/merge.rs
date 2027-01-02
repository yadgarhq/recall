//! Steps 4 to 6 of the read path: the union of the provider lists, the cut to
//! 1,024 bytes, the reranked order and the degraded order (plan § "The read
//! path").
//!
//! **THE FIRST PROVIDER IN REGISTRATION ORDER WINS A URN** (step 4). The union
//! is built from the lists in registration order, not in the order the calls
//! came back, so the winner does not depend on which provider was faster.
//!
//! **THE DEGRADED ORDER IS O-R4's OPTION (a)** (ADR-1662, RQ10): each
//! provider's list in its own provider-score order, the lists interleaved
//! round-robin in registration order, every score 0. A merge of all
//! candidates by `provider_score` is option (c), which `recall.proto` forbids:
//! scores from different providers are not comparable.

use std::collections::HashMap;

use crate::pb::yadgar::rank::v1::RankedDocument;
use crate::pb::yadgar::recall::v1::{Candidate, Hit};

/// The longest snippet a hit carries and `rank` sees (ADR-1665: "Snippets are
/// truncated to 1,024 bytes"). `recall` enforces it as well as each provider
/// (O-R5, decided (a)).
pub const SNIPPET_MAX_BYTES: usize = 1_024;

/// The longest prefix of `snippet` that is at most [`SNIPPET_MAX_BYTES`] bytes
/// and ends on a character boundary.
pub fn cut(snippet: &str) -> &str {
    if snippet.len() <= SNIPPET_MAX_BYTES {
        return snippet;
    }
    let mut end = SNIPPET_MAX_BYTES;
    while !snippet.is_char_boundary(end) {
        end -= 1;
    }
    &snippet[..end]
}

/// One candidate of the union, under the registered name of the provider that
/// won its URN.
#[derive(Clone, Debug, PartialEq)]
pub struct Merged {
    pub provider: String,
    pub candidate: Candidate,
}

impl Merged {
    fn hit(&self, score: f64) -> Hit {
        Hit {
            urn: self.candidate.urn.clone(),
            snippet: self.candidate.snippet.clone(),
            score,
            provider: self.provider.clone(),
            tags: self.candidate.tags.clone(),
            anchor: self.candidate.anchor.clone(),
            heading_path: self.candidate.heading_path.clone(),
        }
    }
}

/// The union of `lists`, given in registration order: deduplicated by URN
/// (the first wins), each snippet cut to [`SNIPPET_MAX_BYTES`].
pub fn union(lists: Vec<(String, Vec<Candidate>)>) -> Vec<Merged> {
    let mut seen = std::collections::HashSet::new();
    let mut merged = Vec::new();
    for (provider, candidates) in lists {
        for mut candidate in candidates {
            if !seen.insert(candidate.urn.clone()) {
                continue;
            }
            candidate.snippet = cut(&candidate.snippet).to_string();
            merged.push(Merged {
                provider: provider.clone(),
                candidate,
            });
        }
    }
    merged
}

/// The hits in `rank`'s order (step 5): score descending, ties by URN, `limit`
/// taken. `None` when the answer does not score every candidate, which is a
/// rank answer `recall` cannot use: the caller then takes the degraded order.
pub fn reranked(pool: &[Merged], ranked: &[RankedDocument], limit: usize) -> Option<Vec<Hit>> {
    let scores: HashMap<&str, f64> = ranked.iter().map(|r| (r.id.as_str(), r.score)).collect();
    let mut hits = pool
        .iter()
        .map(|m| scores.get(m.candidate.urn.as_str()).map(|s| m.hit(*s)))
        .collect::<Option<Vec<Hit>>>()?;
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.urn.cmp(&b.urn)));
    hits.truncate(limit);
    Some(hits)
}

/// The degraded order (step 6, ADR-1662): each provider's list by its own
/// provider score, descending (ties by URN), interleaved round-robin in
/// `order`, every score 0, `limit` taken.
pub fn interleaved(pool: &[Merged], order: &[&str], limit: usize) -> Vec<Hit> {
    let mut lists: Vec<Vec<&Merged>> = order
        .iter()
        .map(|name| pool.iter().filter(|m| m.provider == *name).collect())
        .collect();
    for list in &mut lists {
        list.sort_by(|a, b| {
            b.candidate
                .provider_score
                .total_cmp(&a.candidate.provider_score)
                .then_with(|| a.candidate.urn.cmp(&b.candidate.urn))
        });
    }
    let longest = lists.iter().map(Vec::len).max().unwrap_or(0);
    (0..longest)
        .flat_map(|i| lists.iter().filter_map(move |list| list.get(i)))
        .take(limit)
        .map(|m| m.hit(0.0))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(urn: &str, score: f64) -> Candidate {
        Candidate {
            urn: urn.into(),
            provider_score: score,
            ..Default::default()
        }
    }

    #[test]
    fn cut_keeps_short_snippets_and_ends_on_a_character() {
        assert_eq!(cut("abc"), "abc");
        let exact = "a".repeat(SNIPPET_MAX_BYTES);
        assert_eq!(cut(&exact), exact);
        let euros = "€".repeat(700);
        assert_eq!(cut(&euros).len(), 1_023);
        assert_eq!(cut(&euros), "€".repeat(341));
    }

    #[test]
    fn reranked_refuses_an_answer_that_misses_a_candidate() {
        let pool = union(vec![(
            "memory".into(),
            vec![cand("a", 0.0), cand("b", 0.0)],
        )]);
        let only_a = [RankedDocument {
            id: "a".into(),
            score: 1.0,
            truncated: false,
        }];
        assert_eq!(reranked(&pool, &only_a, 10), None);
    }

    #[test]
    fn reranked_breaks_ties_by_urn() {
        let pool = union(vec![(
            "memory".into(),
            vec![cand("b", 0.0), cand("a", 0.0)],
        )]);
        let ranked: Vec<RankedDocument> = ["b", "a"]
            .map(|id| RankedDocument {
                id: id.into(),
                score: 1.0,
                truncated: false,
            })
            .to_vec();
        let hits = reranked(&pool, &ranked, 10).unwrap();
        assert_eq!(hits[0].urn, "a");
    }

    /// `recall.proto` (ADR-1679): recall passes a candidate's anchor and
    /// heading path to its hit unchanged, on the reranked and the degraded
    /// path alike.
    #[test]
    fn a_hit_carries_its_candidates_anchor_and_heading_path() {
        let section = Candidate {
            anchor: "install".into(),
            heading_path: vec!["Guide".into(), "Install".into()],
            ..cand("w1", 1.0)
        };
        let pool = union(vec![("wiki".into(), vec![section, cand("m1", 1.0)])]);
        let ranked: Vec<RankedDocument> = ["w1", "m1"]
            .map(|id| RankedDocument {
                id: id.into(),
                score: 1.0,
                truncated: false,
            })
            .to_vec();
        for hits in [
            reranked(&pool, &ranked, 10).unwrap(),
            interleaved(&pool, &["wiki"], 10),
        ] {
            let w1 = hits.iter().find(|h| h.urn == "w1").unwrap();
            assert_eq!(w1.anchor, "install");
            assert_eq!(w1.heading_path, ["Guide", "Install"]);
            let m1 = hits.iter().find(|h| h.urn == "m1").unwrap();
            assert!(m1.anchor.is_empty() && m1.heading_path.is_empty());
        }
    }

    #[test]
    fn interleaved_runs_past_the_shorter_list() {
        let pool = union(vec![
            (
                "memory".into(),
                vec![cand("m1", 3.0), cand("m2", 2.0), cand("m3", 1.0)],
            ),
            ("wiki".into(), vec![cand("w1", 1.0)]),
        ]);
        let urns: Vec<String> = interleaved(&pool, &["memory", "wiki"], 10)
            .into_iter()
            .map(|h| h.urn)
            .collect();
        assert_eq!(urns, ["m1", "w1", "m2", "m3"]);
    }
}
