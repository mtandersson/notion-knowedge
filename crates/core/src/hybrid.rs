//! Weighted reciprocal-rank fusion. Native scores are not compared across paths.
use crate::search::{
    HybridSearch, LexicalQuery, LexicalSearch, RetrievalPath, SearchFuture,
    SearchFutureWithFailure, SearchHit, SearchUnavailable, SemanticQuery, SemanticSearch,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Each path contributes weight / (rank_constant + one-based rank).
#[derive(Debug, Clone, Copy)]
pub struct ReciprocalRankFusion {
    pub rank_constant: f64,
    pub semantic_weight: f64,
    pub lexical_weight: f64,
    /// Fixed candidate budget per path, independent of final output limit.
    pub candidate_limit: usize,
}
impl Default for ReciprocalRankFusion {
    fn default() -> Self {
        Self {
            rank_constant: 60.0,
            semantic_weight: 1.0,
            lexical_weight: 1.0,
            candidate_limit: 100,
        }
    }
}
pub struct HybridFusion {
    semantic: Arc<dyn SemanticSearch>,
    lexical: Arc<dyn LexicalSearch>,
    config: ReciprocalRankFusion,
}
impl HybridFusion {
    pub fn new(
        semantic: Arc<dyn SemanticSearch>,
        lexical: Arc<dyn LexicalSearch>,
        config: ReciprocalRankFusion,
    ) -> Result<Self, SearchUnavailable> {
        if !config.rank_constant.is_finite()
            || config.rank_constant < 0.0
            || [config.semantic_weight, config.lexical_weight]
                .iter()
                .any(|w| !w.is_finite() || *w <= 0.0 || *w > 1.0)
            || !(1..=100).contains(&config.candidate_limit)
        {
            return Err(SearchUnavailable);
        }
        Ok(Self {
            semantic,
            lexical,
            config,
        })
    }
}
impl HybridSearch for HybridFusion {
    fn search(&self, query: SemanticQuery) -> SearchFuture<'_> {
        Box::pin(async move {
            self.search_with_failure(query)
                .await
                .map_err(|_| SearchUnavailable)
        })
    }

    fn search_with_failure(&self, query: SemanticQuery) -> SearchFutureWithFailure<'_> {
        Box::pin(async move {
            if query.metadata.validate().is_err()
                || query.query.trim().is_empty()
                || query.query.chars().count() > 4096
                || !(1..=self.config.candidate_limit).contains(&query.limit)
                || [&query.page_ids, &query.root_page_ids]
                    .into_iter()
                    .flatten()
                    .any(|ids| {
                        ids.is_empty()
                            || ids.len() > 100
                            || ids
                                .iter()
                                .any(|id| id.trim().is_empty() || id.chars().count() > 128)
                    })
            {
                return Err(SearchUnavailable.into());
            }
            let lexical_query = LexicalQuery {
                query: query.query.clone(),
                limit: self.config.candidate_limit,
                page_ids: query.page_ids.clone(),
                root_page_ids: query.root_page_ids.clone(),
                metadata: query.metadata.clone(),
            };
            let limit = query.limit;
            let query_text = query.query.clone();
            let semantic = self
                .semantic
                .search_with_failure(SemanticQuery {
                    limit: self.config.candidate_limit,
                    ..query
                })
                .await?;
            let lexical = self.lexical.search(lexical_query).await?;
            Ok(fuse_for(
                semantic,
                lexical,
                self.config,
                limit,
                Some(&query_text),
            )?)
        })
    }
}
#[cfg(test)]
fn fuse(
    semantic: Vec<SearchHit>,
    lexical: Vec<SearchHit>,
    config: ReciprocalRankFusion,
    limit: usize,
) -> Result<Vec<SearchHit>, SearchUnavailable> {
    fuse_for(semantic, lexical, config, limit, None)
}

/// Case- and whitespace-insensitive comparison key for titles and queries.
/// No Unicode normalization: an NFD title simply falls back to plain RRF.
fn title_key(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Move the best-ranked chunk of each page titled exactly as the query to the
/// front, keeping the given order otherwise. Only one chunk per page is
/// promoted, so a long page cannot fill the top results. Re-rankers that sort
/// fused hits again (graph boost) apply this after their own sort.
pub(crate) fn promote_exact_titles(hits: &mut Vec<SearchHit>, query: &str) {
    let wanted = title_key(query);
    if wanted.is_empty() {
        return;
    }
    let mut pages = BTreeSet::new();
    let (front, rest): (Vec<_>, Vec<_>) = std::mem::take(hits).into_iter().partition(|hit| {
        title_key(&hit.source.title) == wanted && pages.insert(hit.source.page_id.clone())
    });
    hits.extend(front);
    hits.extend(rest);
}

/// RRF, except that chunks of a page whose title equals the whole query rank
/// first (in fused order among themselves). A page named exactly what was
/// asked for is the strongest generic evidence there is, yet RRF can bury it
/// when only one path finds it: lexical rank 1 alone scores 1/61, below many
/// pages both paths rank modestly. Reported scores stay the fused RRF scores.
fn fuse_for(
    semantic: Vec<SearchHit>,
    lexical: Vec<SearchHit>,
    config: ReciprocalRankFusion,
    limit: usize,
    query: Option<&str>,
) -> Result<Vec<SearchHit>, SearchUnavailable> {
    let mut lexical_ranks = BTreeMap::new();
    let mut candidates: BTreeMap<(String, String), (SearchHit, f64)> = BTreeMap::new();
    for (hits, path, weight) in [
        (semantic, RetrievalPath::Semantic, config.semantic_weight),
        (lexical, RetrievalPath::Lexical, config.lexical_weight),
    ] {
        if hits.len() > config.candidate_limit {
            return Err(SearchUnavailable);
        }
        let mut seen = BTreeSet::new();
        for (index, mut hit) in hits.into_iter().enumerate() {
            hit.normalize_lexical_matches()?;
            if path == RetrievalPath::Semantic && !hit.lexical_matches.is_empty() {
                return Err(SearchUnavailable);
            }
            if !hit.score.is_finite()
                || hit.source.page_id.is_empty()
                || hit.source.chunk_id.is_empty()
                || hit.source.url.is_empty()
                || hit.text.chars().count() > 2000
                || hit.semantic_span.is_some_and(|span| {
                    path != RetrievalPath::Semantic || span.start_byte >= span.end_byte
                })
            {
                return Err(SearchUnavailable);
            }
            let key = (hit.source.page_id.clone(), hit.source.chunk_id.clone());
            if !seen.insert(key.clone()) {
                continue;
            }
            if path == RetrievalPath::Lexical && weight > 0.0 {
                lexical_ranks.insert(key.clone(), index);
            }
            let contribution = weight / (config.rank_constant + (index + 1) as f64);
            hit.matched_paths = vec![path];
            match candidates.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((hit, contribution));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (existing, score) = entry.get_mut();
                    // Conflicting snapshots cannot be presented as one trustworthy chunk.
                    if existing.source.last_edited_time != hit.source.last_edited_time
                        || (existing.semantic_span.is_none() && existing.text != hit.text)
                        || existing.source.url != hit.source.url
                        || existing.source.title != hit.source.title
                        || existing.source.heading_path != hit.source.heading_path
                        || existing.source.block_id != hit.source.block_id
                    {
                        return Err(SearchUnavailable);
                    }
                    existing.matched_paths.push(path);
                    existing.lexical_matches.extend(hit.lexical_matches);
                    existing.normalize_lexical_matches()?;
                    *score += contribution;
                }
            }
        }
    }
    let mut ranked: Vec<_> = candidates.into_iter().collect();
    ranked.sort_by(|(ka, (_, sa)), (kb, (_, sb))| {
        sb.total_cmp(sa)
            .then_with(|| {
                lexical_ranks
                    .get(ka)
                    .copied()
                    .unwrap_or(usize::MAX)
                    .cmp(&lexical_ranks.get(kb).copied().unwrap_or(usize::MAX))
            })
            .then_with(|| ka.cmp(kb))
    });
    let mut hits: Vec<SearchHit> = ranked
        .into_iter()
        .map(|(_, (mut hit, score))| {
            hit.score = score as f32;
            hit
        })
        .collect();
    if let Some(query) = query {
        promote_exact_titles(&mut hits, query);
    }
    hits.truncate(limit);
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::SearchSource;
    fn hit(id: &str) -> SearchHit {
        SearchHit {
            text: id.into(),
            score: 999.0,
            lexical_matches: Vec::new(),
            semantic_span: None,
            matched_paths: vec![],
            source: SearchSource {
                last_edited_time: "2026-10-07T12:00:00Z".into(),
                page_id: "page".into(),
                chunk_id: id.into(),
                url: "https://example.invalid/page".into(),
                title: "Title".into(),
                heading_path: vec![],
                block_id: None,
            },
        }
    }
    fn dictionary_match() -> crate::search::LexicalMatch {
        crate::search::LexicalMatch::LexicalDictionaryV1 {
            manifest_digest: "a".repeat(64),
            field: "title".into(),
            planner_ordinal: 0,
        }
    }
    #[test]
    fn raw_property_text_evidence_is_accepted_and_unknown_fields_are_refused() {
        let mut hit = hit("property");
        hit.lexical_matches = vec![
            crate::search::LexicalMatch::Raw {
                field: "property_text".into(),
            },
            crate::search::LexicalMatch::Raw {
                field: "text".into(),
            },
        ];
        assert!(hit.normalize_lexical_matches().is_ok());
        hit.lexical_matches = vec![crate::search::LexicalMatch::Raw {
            field: "url".into(),
        }];
        assert!(hit.normalize_lexical_matches().is_err());
    }
    #[test]
    fn overlapping_rankers_preserve_dictionary_evidence_without_changing_rrf() {
        let baseline = fuse(
            vec![hit("joined")],
            vec![hit("joined")],
            ReciprocalRankFusion::default(),
            1,
        )
        .unwrap();
        let mut lexical = hit("joined");
        let raw = crate::search::LexicalMatch::Raw {
            field: "text".into(),
        };
        lexical.lexical_matches = vec![dictionary_match(), raw.clone(), dictionary_match()];
        let output = fuse(
            vec![hit("joined")],
            vec![lexical],
            ReciprocalRankFusion::default(),
            1,
        )
        .unwrap();
        assert_eq!(output[0].score, baseline[0].score);
        assert_eq!(output[0].text, baseline[0].text);
        assert_eq!(output[0].source.chunk_id, baseline[0].source.chunk_id);
        assert_eq!(
            output[0].matched_paths,
            [RetrievalPath::Semantic, RetrievalPath::Lexical]
        );
        assert_eq!(output[0].lexical_matches, [raw, dictionary_match()]);
        let mut invalid_semantic = hit("joined");
        invalid_semantic.lexical_matches = vec![dictionary_match()];
        assert!(
            fuse(
                vec![invalid_semantic],
                vec![],
                ReciprocalRankFusion::default(),
                1
            )
            .is_err()
        );
    }
    #[test]
    fn public_evidence_is_optional_bounded_canonical_and_validated() {
        use crate::search::LexicalMatch;
        let mut result = hit("source");
        assert!(
            serde_json::to_value(&result)
                .unwrap()
                .get("lexical_matches")
                .is_none()
        );
        result.lexical_matches = ["page_id", "chunk_id", "title", "text"]
            .into_iter()
            .map(|field| LexicalMatch::Raw {
                field: field.into(),
            })
            .collect();
        for ordinal in 0..8 {
            for field in ["title", "text"] {
                result
                    .lexical_matches
                    .push(LexicalMatch::LexicalDictionaryV1 {
                        manifest_digest: "a".repeat(64),
                        field: field.into(),
                        planner_ordinal: ordinal,
                    });
            }
        }
        result.lexical_matches.reverse();
        result.normalize_lexical_matches().unwrap();
        assert_eq!(result.lexical_matches.len(), 20);
        assert!(
            result
                .lexical_matches
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        );
        result.lexical_matches.push(dictionary_match());
        assert!(result.normalize_lexical_matches().is_err());
        for evidence in [
            LexicalMatch::Raw {
                field: "root_page_id".into(),
            },
            LexicalMatch::LexicalDictionaryV1 {
                manifest_digest: "a".repeat(64),
                field: "page_id".into(),
                planner_ordinal: 0,
            },
            LexicalMatch::LexicalDictionaryV1 {
                manifest_digest: "A".repeat(64),
                field: "text".into(),
                planner_ordinal: 0,
            },
            LexicalMatch::LexicalDictionaryV1 {
                manifest_digest: "a".repeat(63),
                field: "text".into(),
                planner_ordinal: 0,
            },
            LexicalMatch::LexicalDictionaryV1 {
                manifest_digest: "a".repeat(64),
                field: "text".into(),
                planner_ordinal: 8,
            },
        ] {
            result.lexical_matches = vec![evidence];
            assert!(result.normalize_lexical_matches().is_err());
        }
    }
    #[test]
    fn disagreement_merges_shared_chunks_and_retains_single_path_candidates() {
        let results = fuse(
            vec![hit("semantic"), hit("shared")],
            vec![hit("lexical"), hit("shared")],
            ReciprocalRankFusion::default(),
            3,
        )
        .unwrap();
        assert_eq!(
            results
                .iter()
                .map(|h| h.source.chunk_id.as_str())
                .collect::<Vec<_>>(),
            ["shared", "lexical", "semantic"]
        );
        assert_eq!(
            results[0].matched_paths,
            [RetrievalPath::Semantic, RetrievalPath::Lexical]
        );
        assert_eq!(results[1].matched_paths, [RetrievalPath::Lexical]);
        assert_eq!(results[2].matched_paths, [RetrievalPath::Semantic]);
        assert!((results[0].score - 2.0 / 62.0).abs() < 1e-7);
    }
    #[test]
    fn tied_fusion_prefers_lexical_rank_over_canonical_id() {
        let results = fuse(
            vec![hit("a"), hit("z")],
            vec![hit("z"), hit("a")],
            ReciprocalRankFusion::default(),
            2,
        )
        .unwrap();
        assert_eq!(results[0].score, results[1].score);
        assert_eq!(results[0].source.chunk_id, "z");
        assert_eq!(
            results[0].matched_paths,
            [RetrievalPath::Semantic, RetrievalPath::Lexical]
        );
    }
    #[test]
    fn a_page_titled_exactly_as_the_query_ranks_first() {
        let titled = |id: &str, title: &str| {
            let mut hit = hit(id);
            hit.source.page_id = id.into();
            hit.source.title = title.into();
            hit
        };
        // Both paths agree on "a" and "b"; only lexical finds the exact title.
        let semantic = vec![titled("a", "MCP test"), titled("b", "Other test")];
        let lexical = vec![
            titled("t", "Thaimat test 2"),
            titled("a", "MCP test"),
            titled("b", "Other test"),
        ];
        let config = ReciprocalRankFusion::default();
        let plain = fuse(semantic.clone(), lexical.clone(), config, 3).unwrap();
        assert_eq!(plain[2].source.chunk_id, "t", "plain RRF buries it");
        let results = fuse_for(
            semantic.clone(),
            lexical.clone(),
            config,
            3,
            Some("  thaimat   TEST 2 "),
        )
        .unwrap();
        assert_eq!(results[0].source.chunk_id, "t");
        assert!(results[0].score < results[1].score, "scores stay RRF");
        // Only the best chunk of the titled page is promoted.
        let mut second = titled("t2", "Ärtsoppa");
        second.source.page_id = "soup".into();
        let mut first = titled("t1", "Ärtsoppa");
        first.source.page_id = "soup".into();
        let soup = fuse_for(
            semantic.clone(),
            vec![
                first,
                second,
                titled("a", "MCP test"),
                titled("b", "Other test"),
            ],
            config,
            4,
            Some("ärtsoppa"),
        )
        .unwrap();
        assert_eq!(soup[0].source.chunk_id, "t1");
        assert_ne!(soup[1].source.chunk_id, "t2");
        // A partial title match is not an exact title match.
        let partial = fuse_for(semantic, lexical, config, 3, Some("thaimat")).unwrap();
        assert_eq!(partial[2].source.chunk_id, "t");
    }
    #[test]
    fn lexical_rank_does_not_override_a_stronger_fused_score() {
        let results = fuse(
            vec![hit("a"), hit("b"), hit("z")],
            vec![hit("z"), hit("b"), hit("a")],
            ReciprocalRankFusion {
                lexical_weight: 0.5,
                ..Default::default()
            },
            3,
        )
        .unwrap();
        assert_eq!(results[0].source.chunk_id, "a");
        assert!(results[0].score > results[1].score);
        let semantic_only = fuse(
            vec![hit("z"), hit("a")],
            vec![],
            ReciprocalRankFusion::default(),
            2,
        )
        .unwrap();
        assert_eq!(semantic_only[0].source.chunk_id, "z");
    }
    #[test]
    fn tied_semantic_only_candidates_use_stable_canonical_identity() {
        let config = ReciprocalRankFusion {
            rank_constant: f64::MAX,
            ..Default::default()
        };
        for ids in [["z", "a"], ["a", "z"]] {
            let results = fuse(ids.into_iter().map(hit).collect(), vec![], config, 2).unwrap();
            assert_eq!(results[0].score, results[1].score);
            assert_eq!(results[0].source.chunk_id, "a");
            assert_eq!(results[1].source.chunk_id, "z");
            assert!(
                results
                    .iter()
                    .all(|hit| hit.matched_paths == [RetrievalPath::Semantic])
            );
        }
    }
    #[test]
    fn zero_weight_paths_are_rejected_at_construction() {
        struct Empty;
        impl SemanticSearch for Empty {
            fn search(&self, _: SemanticQuery) -> SearchFuture<'_> {
                Box::pin(async { Ok(vec![]) })
            }
        }
        impl LexicalSearch for Empty {
            fn search(&self, _: LexicalQuery) -> SearchFuture<'_> {
                Box::pin(async { Ok(vec![]) })
            }
        }
        for config in [
            ReciprocalRankFusion {
                lexical_weight: 0.0,
                ..Default::default()
            },
            ReciprocalRankFusion {
                semantic_weight: 0.0,
                ..Default::default()
            },
        ] {
            assert!(HybridFusion::new(Arc::new(Empty), Arc::new(Empty), config).is_err());
        }
    }
    #[test]
    fn repeated_candidates_do_not_gain_duplicate_rank_credit() {
        let results = fuse(
            vec![hit("a"), hit("a"), hit("b")],
            vec![hit("b")],
            ReciprocalRankFusion::default(),
            2,
        )
        .unwrap();
        assert_eq!(results[0].source.chunk_id, "b");
        assert_eq!(results[1].matched_paths, [RetrievalPath::Semantic]);
        assert!((results[1].score - 1.0 / 61.0).abs() < 1e-7);
    }
    #[test]
    fn weights_and_rank_constant_control_order_and_scores() {
        let config = ReciprocalRankFusion {
            rank_constant: 0.0,
            semantic_weight: 0.1,
            ..Default::default()
        };
        let results = fuse(vec![hit("a")], vec![hit("b")], config, 1).unwrap();
        assert_eq!(results[0].source.chunk_id, "b");
        assert_eq!(results[0].score, 1.0);
    }
    #[test]
    fn empty_rankers_and_conflicting_snapshots_are_explicit() {
        assert!(
            fuse(vec![], vec![], ReciprocalRankFusion::default(), 3)
                .unwrap()
                .is_empty()
        );
        let mut conflicting = hit("a");
        conflicting.text = "changed".into();
        assert!(
            fuse(
                vec![hit("a")],
                vec![conflicting],
                ReciprocalRankFusion::default(),
                1
            )
            .is_err()
        );
        let mut different_edit = hit("a");
        different_edit.source.last_edited_time = "2026-10-07T13:00:00Z".into();
        assert!(
            fuse(
                vec![hit("a")],
                vec![different_edit],
                ReciprocalRankFusion::default(),
                1
            )
            .is_err()
        );
        assert_eq!(
            fuse(vec![], vec![hit("a")], ReciprocalRankFusion::default(), 1).unwrap()[0]
                .matched_paths,
            [RetrievalPath::Lexical]
        );
    }
}
