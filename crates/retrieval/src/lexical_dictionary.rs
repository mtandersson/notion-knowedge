//! Literal dictionary planning only. No network, corpus, judgments or search calls.
//!
//! Construction is private to this module: the offline importer will produce a
//! verified immutable dictionary. Runtime installation is a separate contract.
mod bundle;
mod import;
pub use bundle::{AssetInfo, prepare_archive};
pub use import::ImportError;

use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};
use unicode_segmentation::UnicodeSegmentation;

const MAX_POSITIONS: usize = 128;
const MAX_UNITS: usize = 8;
const MAX_TARGETS: usize = 4;
const MAX_PHRASES: usize = 8;
// Omission diagnostics rely on every matched unit getting its first target.
const _: () = assert!(MAX_UNITS <= MAX_PHRASES);

/// Versioned semantics; identity also binds source, lockfile and Unicode tables.
pub const PLANNER_VERSION: &str = "literal-en-sv-query-expansion-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
struct Edge {
    source: Box<str>,
    target: Box<str>,
    /// One-based ordinal in the public source, never a private content ID.
    entry: u32,
}

/// Immutable sorted literal relations. Loading/construction is not a tool input.
#[derive(Debug)]
pub struct Dictionary {
    edges: Box<[Edge]>,
    manifest_digest: Box<str>,
}
impl Dictionary {
    /// Canonical identity verified by the loader, including importer and Unicode tables.
    pub fn importer_identity_sha256(&self) -> String {
        bundle::importer_identity_sha256()
    }
    /// Verified complete asset digest used by trusted binding and match evidence.
    pub fn manifest_digest(&self) -> &str {
        &self.manifest_digest
    }
}

/// Public-asset provenance; generated text is for the native literal FTS executor.
/// Do not log or expose this structure via diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub struct Phrase {
    text: Box<str>,
    entry: u32,
    ordinal: u8,
}
impl Phrase {
    pub fn text(&self) -> &str {
        &self.text
    }
    pub fn entry_ordinal(&self) -> u32 {
        self.entry
    }
    pub fn planner_ordinal(&self) -> u8 {
        self.ordinal
    }
}

/// Bounded counters contain no original or generated query strings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    pub examined_positions: u16,
    pub matched_units: u8,
    pub ambiguous_units: u8,
    pub unmatched_positions: u16,
    pub position_limit: bool,
    pub unit_limit: bool,
    pub phrase_limit: bool,
    /// Word positions never examined because the position or unit budget
    /// stopped planning (saturating; bounded by the query length validator).
    pub budget_skipped_positions: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bypass {
    None,
    QuotedPhrase,
    ExactIdentifier,
}

pub struct Plan {
    phrases: Vec<Phrase>,
    /// Planner ordinals reachable from each matched, unambiguous unit.
    /// Text-free; used only to attribute zero FTS hits per unit.
    unit_ordinals: Vec<Vec<u8>>,
    pub counters: Counters,
    pub bypass: Bypass,
}
impl Plan {
    pub fn phrases(&self) -> &[Phrase] {
        &self.phrases
    }
    /// Count matched, unambiguous units that produced at least one phrase
    /// where none of their phrases had a hit. `hit` is indexed by ordinal.
    pub fn zero_hit_units(&self, hit: &[bool]) -> u8 {
        let count = self
            .unit_ordinals
            .iter()
            .filter(|ordinals| {
                !ordinals.is_empty()
                    && ordinals
                        .iter()
                        .all(|o| !hit.get(usize::from(*o)).copied().unwrap_or(false))
            })
            .count();
        u8::try_from(count).unwrap_or(u8::MAX)
    }
}

fn normalized(text: &str) -> String {
    text.nfc().flat_map(char::to_lowercase).nfc().collect()
}

/// Reject punctuation/operators rather than turning them into unrelated words.
fn literal(text: &str) -> Option<String> {
    let normalized = normalized(text);
    if normalized
        .chars()
        .any(|c| !c.is_alphabetic() && !is_combining_mark(c) && !c.is_whitespace())
    {
        return None;
    }
    let words: Vec<_> = normalized.unicode_words().collect();
    if !(1..=4).contains(&words.len()) || words.iter().any(|w| w.chars().count() > 64) {
        return None;
    }
    Some(words.join(" "))
}

impl Dictionary {
    /// The owning adapter must recognize exact stable IDs against its validated
    /// query/ID contract before calling; this boolean is never client policy.
    /// Lookup scans at most 128 positions; no recursive translation is performed.
    pub fn plan(&self, query: &str, exact_identifier: bool) -> Plan {
        // Bound scanning before trim or quoted-phrase detection, including
        // direct callers that have not passed the outer query validator.
        if query.chars().take(4097).count() > 4096 {
            return Plan {
                phrases: Vec::new(),
                unit_ordinals: Vec::new(),
                counters: Counters {
                    position_limit: true,
                    ..Counters::default()
                },
                bypass: Bypass::None,
            };
        }
        let trimmed = query.trim();
        let quoted = trimmed
            .strip_prefix('"')
            .and_then(|q| q.strip_suffix('"'))
            .is_some_and(|q| !q.trim().is_empty() && !q.contains('"'));
        let bypass = if exact_identifier {
            Bypass::ExactIdentifier
        } else if quoted {
            Bypass::QuotedPhrase
        } else {
            Bypass::None
        };
        let mut plan = Plan {
            phrases: Vec::new(),
            unit_ordinals: Vec::new(),
            counters: Counters::default(),
            bypass,
        };
        if bypass != Bypass::None {
            return plan;
        }
        let copy = normalized(query);
        let mut indices = copy.unicode_word_indices();
        let all: Vec<_> = indices.by_ref().take(MAX_POSITIONS + 1).collect();
        plan.counters.position_limit = all.len() > MAX_POSITIONS;
        // Count without retaining text; the 4096-char guard bounds this scan.
        let beyond = all.len().saturating_sub(MAX_POSITIONS) + indices.count();
        let words = &all[..all.len().min(MAX_POSITIONS)];
        let mut units: Vec<Vec<&Edge>> = Vec::new();
        let mut position = 0;
        while position < words.len() {
            if usize::from(plan.counters.matched_units) == MAX_UNITS {
                plan.counters.unit_limit = true;
                break;
            }
            let mut matched = None;
            for count in (1..=4.min(words.len() - position)).rev() {
                let start = words[position].0;
                let (end, word) = words[position + count - 1];
                let Some(unit) = literal(&copy[start..end + word.len()]) else {
                    continue;
                };
                let first = self
                    .edges
                    .partition_point(|edge| edge.source.as_ref() < unit.as_str());
                let last = self
                    .edges
                    .partition_point(|edge| edge.source.as_ref() <= unit.as_str());
                if first != last {
                    matched = Some((count, &self.edges[first..last]));
                    break;
                }
            }
            if let Some((count, edges)) = matched {
                position += count;
                plan.counters.matched_units += 1;
                // Source/target canonicalization leaves one edge per relation.
                if edges.len() > MAX_TARGETS {
                    plan.counters.ambiguous_units = plan.counters.ambiguous_units.saturating_add(1);
                } else {
                    units.push(edges.iter().collect());
                }
            } else {
                position += 1;
                plan.counters.unmatched_positions += 1;
            }
        }
        plan.counters.examined_positions = position as u16;
        plan.counters.budget_skipped_positions =
            u16::try_from(words.len().saturating_sub(position) + beyond).unwrap_or(u16::MAX);
        let mut seen = std::collections::BTreeMap::new();
        let mut unit_ordinals = vec![Vec::new(); units.len()];
        for target_index in 0..MAX_TARGETS {
            for (unit_index, unit) in units.iter().enumerate() {
                let Some(edge) = unit.get(target_index) else {
                    continue;
                };
                if let Some(ordinal) = seen.get(edge.target.as_ref()) {
                    unit_ordinals[unit_index].push(*ordinal);
                    continue;
                }
                if plan.phrases.len() == MAX_PHRASES {
                    plan.counters.phrase_limit = true;
                    continue;
                }
                let ordinal = plan.phrases.len() as u8;
                seen.insert(edge.target.as_ref(), ordinal);
                unit_ordinals[unit_index].push(ordinal);
                plan.phrases.push(Phrase {
                    text: edge.target.clone(),
                    entry: edge.entry,
                    ordinal,
                });
            }
        }
        // Round-robin over at most MAX_UNITS == MAX_PHRASES units always
        // emits (or shares) each unit's first target, so the phrase budget
        // only drops secondary targets and never leaves a unit phrase-less.
        plan.unit_ordinals = unit_ordinals;
        plan
    }
}

/// Deterministic data fixtures for adapter integration tests. Shipping feature
/// configurations do not include this constructor; no environment/tool input
/// can select it as an asset loader.
#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_fixtures {
    use super::*;
    pub fn dictionary(pairs: &[(&str, &str)]) -> Dictionary {
        let mut edges = Vec::new();
        for (i, (source, target)) in pairs.iter().enumerate() {
            let source = literal(source).unwrap();
            let target = literal(target).unwrap();
            edges.push(Edge {
                source: source.clone().into(),
                target: target.clone().into(),
                entry: i as u32 + 1,
            });
            edges.push(Edge {
                source: target.into(),
                target: source.into(),
                entry: i as u32 + 1,
            });
        }
        edges.sort_by(|a, b| (&a.source, &a.target, a.entry).cmp(&(&b.source, &b.target, b.entry)));
        edges.dedup_by(|a, b| a.source == b.source && a.target == b.target);
        let manifest_digest = import::sha256(format!("{edges:?}").as_bytes()).into();
        Dictionary {
            edges: edges.into_boxed_slice(),
            manifest_digest,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    pub(crate) use super::test_fixtures::dictionary;
    use super::*;
    fn texts(plan: &Plan) -> Vec<&str> {
        plan.phrases().iter().map(Phrase::text).collect()
    }
    #[test]
    fn literal_bidirectional_lookup_normalizes_without_recursive_synonyms() {
        let dictionary = dictionary(&[("island", "ö"), ("river", "flod"), ("stream", "flod")]);
        assert_eq!(texts(&dictionary.plan("O\u{308}", false)), ["island"]);
        assert_eq!(texts(&dictionary.plan("RIVER", false)), ["flod"]);
        assert_eq!(texts(&dictionary.plan("flod", false)), ["river", "stream"]);
        assert!(dictionary.plan("rivers unknown", false).phrases.is_empty());
        assert!(dictionary.plan("島", false).phrases.is_empty());
    }
    #[test]
    fn longest_nonoverlapping_units_preserve_punctuation_boundaries() {
        let dictionary = dictionary(&[("ice cream", "glass"), ("ice", "is"), ("cream", "grädde")]);
        assert_eq!(
            texts(&dictionary.plan("ice cream ice", false)),
            ["glass", "is"]
        );
        assert_eq!(
            texts(&dictionary.plan("ice, cream", false)),
            ["is", "grädde"]
        );
        assert!(literal("a OR(b)").is_none());
        assert!(literal("a-b").is_none());
        assert!(literal(&"a".repeat(65)).is_none());
    }
    #[test]
    fn quoted_queries_and_exact_identifiers_do_not_expand() {
        let dictionary = dictionary(&[("island", "ö")]);
        let quoted = dictionary.plan(" \"island\" ", false);
        assert_eq!(quoted.bypass, Bypass::QuotedPhrase);
        assert!(quoted.phrases.is_empty());
        let exact = dictionary.plan("island", true);
        assert_eq!(exact.bypass, Bypass::ExactIdentifier);
        assert!(exact.phrases.is_empty());
    }
    #[test]
    fn ambiguous_units_are_skipped_and_round_robin_is_deterministic() {
        let dictionary = dictionary(&[
            ("bank", "strand"),
            ("bank", "bänk"),
            ("bank", "bank"),
            ("bank", "vall"),
            ("bank", "lager"),
            ("light", "ljus"),
            ("light", "lätt"),
            ("dark", "mörk"),
            ("dark", "dyster"),
        ]);
        let plan = dictionary.plan("bank light dark", false);
        assert_eq!(plan.counters.ambiguous_units, 1);
        assert_eq!(texts(&plan), ["ljus", "dyster", "lätt", "mörk"]);
        assert_eq!(
            texts(&plan),
            texts(&dictionary.plan("bank light dark", false))
        );
    }
    #[test]
    fn omission_counters_attribute_budget_and_zero_hit_units_without_text() {
        let pairs: Vec<(String, String)> = "abcdefghi"
            .chars()
            .map(|c| (c.to_string(), format!("{c}{c}")))
            .collect();
        let refs: Vec<_> = pairs
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        let dictionary = dictionary(&refs);
        let plan = dictionary.plan("a b c d e f g h i x y", false);
        assert!(plan.counters.unit_limit);
        assert_eq!(plan.counters.matched_units, 8);
        assert_eq!(plan.counters.examined_positions, 8);
        assert_eq!(plan.counters.budget_skipped_positions, 3);
        let long = dictionary.plan(&"x ".repeat(130), false);
        assert!(long.counters.position_limit);
        assert_eq!(long.counters.unmatched_positions, 128);
        assert_eq!(long.counters.budget_skipped_positions, 2);

        let mut hits = vec![false; plan.phrases().len()];
        assert_eq!(plan.zero_hit_units(&hits), 8);
        hits[0] = true;
        assert_eq!(plan.zero_hit_units(&hits), 7);
        // A unit whose target duplicates another unit's phrase shares its hits.
        let shared = super::test_fixtures::dictionary(&[("river", "flod"), ("stream", "flod")]);
        let plan = shared.plan("river stream", false);
        assert_eq!(plan.phrases().len(), 1);
        assert_eq!(plan.zero_hit_units(&[false]), 2);
        assert_eq!(plan.zero_hit_units(&[true]), 0);
    }
    #[test]
    fn overlong_quoted_and_whitespace_inputs_stop_before_bypass_scanning() {
        let dictionary = dictionary(&[("island", "ö")]);
        for query in [
            " ".repeat(100_000),
            format!("\"{}\"", "island ".repeat(20_000)),
        ] {
            let plan = dictionary.plan(&query, false);
            assert!(plan.counters.position_limit);
            assert_eq!(plan.counters.examined_positions, 0);
            assert_eq!(plan.bypass, Bypass::None);
            assert!(plan.phrases().is_empty());
        }
    }
    #[test]
    fn round_robin_phrase_cap_and_ambiguous_units_share_first_eight_unit_budget() {
        let dictionary = dictionary(&[
            ("red", "röd"),
            ("red", "rött"),
            ("red", "röda"),
            ("red", "rodnad"),
            ("blue", "blå"),
            ("blue", "blått"),
            ("blue", "blåa"),
            ("blue", "blånad"),
            ("green", "grön"),
            ("green", "grönt"),
            ("green", "gröna"),
            ("green", "grönska"),
            ("bank", "bank"),
            ("bank", "bänk"),
            ("bank", "strand"),
            ("bank", "vall"),
            ("bank", "lager"),
        ]);
        let plan = dictionary.plan("red blue green", false);
        assert_eq!(plan.phrases().len(), 8);
        assert!(plan.counters.phrase_limit);
        assert_eq!(texts(&plan)[..3], ["rodnad", "blå", "grön"]);
        let plan = dictionary.plan("bank bank bank bank bank bank bank bank red", false);
        assert_eq!(plan.counters.matched_units, 8);
        assert_eq!(plan.counters.ambiguous_units, 8);
        assert!(plan.counters.unit_limit);
        assert!(plan.phrases().is_empty());
    }
    #[test]
    fn lookup_and_output_caps_are_explicit_without_query_text() {
        let pairs: Vec<_> = (0..10)
            .map(|i| {
                (
                    format!("word{}", char::from(b'a' + i)),
                    format!("term{}", char::from(b'a' + i)),
                )
            })
            .collect();
        let refs: Vec<_> = pairs
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        let dictionary = dictionary(&refs);
        let query = pairs
            .iter()
            .map(|p| p.0.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let plan = dictionary.plan(&query, false);
        assert_eq!(plan.phrases.len(), 8);
        assert!(plan.counters.unit_limit);
        let plan = dictionary.plan(&"unknown ".repeat(129), false);
        assert!(plan.counters.position_limit);
        assert_eq!(plan.counters.examined_positions, 128);
    }
}
