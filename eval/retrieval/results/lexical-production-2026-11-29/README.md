# Current-main lexical quality baseline, 2026-11-29 (#852)

[Hosted measurement run 46320255414](https://github.com/mtandersson/notion-knowedge/actions/runs/46320255414)
built the release production adapter once and measured both unchanged fictional
corpora with lexical expansion **OFF** and **ON** on that same build. Source:
current main after #843 (exact-title promotion), #845 (property_text indexing),
#850 and #863 (property_text evidence accepted). Graph is OFF. Every ranking
report was byte-identical on repeat (see each `provenance.json`).

This is the shared baseline for #853, #854, #855, #857 and #858. It is
measurement, not acceptance: both original policies (G1 and offline cutover)
still fail for the personal corpus in both modes, as recorded in
`quality-policies.json`. No model, corpus, query, judgment, metric or gate
was changed.

## Summary (macro, top-k 10)

| Expansion | Corpus | Path | Recall@5 | MRR | nDCG@5 |
| --- | --- | --- | ---: | ---: | ---: |
| OFF | personal | vector | 0.9306 | 0.6958 | 0.7003 |
| OFF | personal | fts | 0.7361 | 0.7060 | 0.6297 |
| OFF | personal | hybrid | 0.9306 | 0.7928 | 0.7628 |
| OFF | exact | vector | 1.0000 | 0.8750 | 0.9077 |
| OFF | exact | fts | 1.0000 | 1.0000 | 1.0000 |
| OFF | exact | hybrid | 1.0000 | 1.0000 | 1.0000 |
| ON | personal | vector | 0.9306 | 0.6958 | 0.7003 |
| ON | personal | fts | 0.8056 | 0.6847 | 0.6759 |
| ON | personal | hybrid | 0.9236 | 0.7403 | 0.7463 |
| ON | exact | vector | 1.0000 | 0.8750 | 0.9077 |
| ON | exact | fts | 1.0000 | 1.0000 | 1.0000 |
| ON | exact | hybrid | 1.0000 | 1.0000 | 1.0000 |

## Availability vs ordering (personal corpus)

`<corpus>-availability.json` classifies every judged source that is missing
from the top 5. `ordered_low` means it is ranked deeper: within the top 10, or,
for FTS, within the top-100 candidate diagnostic. `absent` means it is not
found at that depth. For vector and hybrid only the top 10 is captured, so
there `absent` means "not in the top 10", not "absent from candidates". Only
FTS has a deeper candidate list. The dataset's categories are semantic,
date_status, cross_link and exact_name. There is no separate bilingual
category: the language cohorts are in `<corpus>-cohorts.json`. exact_name and
the exact-identifier corpus have no misses in either mode. Counts below are
(ordered_low, absent):

| Path | Category | OFF | ON |
| --- | --- | ---: | ---: |
| FTS | semantic | 0, 6 | 0, 4 |
| FTS | date_status | 2, 3 | 3, 1 |
| FTS | cross_link | 1, 1 | 1, 1 |
| Hybrid | semantic | 2, 0 | 1, 1 |
| Hybrid | date_status | 2, 2 | 3, 2 |
| Vector | semantic | 1, 0 | 1, 0 |
| Vector | date_status | 4, 3 | 4, 3 |

## Reading

- **Expansion OFF:** current main reproduces the vector and FTS summary of
  [the 2026-10-18 baseline](../production-qwen-2026-10-18-personal-ranking.json)
  exactly. Hybrid nDCG@5 is 0.7628 now against 0.7605 there.
- **Expansion ON:** FTS recall rises from 0.736 to 0.806, mostly by turning
  absent semantic and date_status sources into candidates. Hybrid MRR drops
  from 0.793 to 0.740 and nDCG@5 from 0.763 to 0.746. This is the #602
  ordering regression, and it persists on current main.
- **date_status:** misses are split between ordering and absence in every
  path, so filters (#857) and ordering (#853) each address part of them.
- **Exact identifiers:** unchanged and perfect for FTS and hybrid in both
  modes.

The index, state databases and Lance files are not retained. Manifests,
snapshots, adapter inputs and outputs, measurements and every report are.
