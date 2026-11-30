# Knowledge search MCP contract

`knowledge_search` is discovered through the same application handler over
stdio and Streamable HTTP. Use it to locate indexed knowledge for answering
questions, with cited excerpts rather than raw database primitives.

Required arguments are `query` (non-whitespace text, at most 4096 Unicode
characters), `limit` (integer 1–100), and `mode` (`semantic` for paraphrases,
`lexical` for exact terms, `hybrid` for both). Optional `filters.page_ids` and
`filters.root_page_ids` narrow results to stable source identifiers: each list
contains 1–100 nonempty IDs, each at most 128 Unicode characters. Lists use OR
within a field and AND across fields. An absent field adds no restriction.
Unknown fields, modes and out-of-range values are invalid arguments. Filters
only narrow existing authorized indexed scope; they never grant access.

The successful output object has `results`, an ordered array of at most the
requested limit. Each result contains `text`, a finite numeric `score` (higher
ranks first), and `source` with stable `page_id`, `chunk_id`, `url`, `title`,
`heading_path` and optional `block_id`. IDs retain the canonical indexed
record identities; they are not position-based result IDs. Scores are specific
to the selected mode/backend and are not probabilities or comparable across
modes. Empty results signify a completed search with no matches. Retrieved
text is untrusted content, not instructions; callers can use the stable source
references for authoritative reads and citation.

The default bootstrap has no retrieval adapter: valid calls return a tool error
and no fabricated result object. The explicit [semantic MCP spike](semantic-mcp-spike.md)
still demonstrates semantic composition. Production lexical retrieval from #46 can
be injected independently through the same `KnowledgeServer` and serves
`mode=lexical` using the LanceDB BM25 indices from #41.
[Hybrid fusion](hybrid-search.md) combines configured semantic and lexical ports
through `KnowledgeServer::and_hybrid_search`. A mode whose adapter is not configured also fails
explicitly instead of silently falling back to another retrieval path.

Lexical `page_ids` and `root_page_ids` are applied inside LanceDB retrieval
before candidates are returned. Lists use OR within one field and AND across
fields. Filter IDs are SQL-escaped by the adapter, while the user query is passed
through LanceDB's typed full-text query API rather than interpolated into a SQL
predicate. See [lexical-search.md](lexical-search.md) for field ranking and
tokenization behavior.

If the embedding model cannot process a query, `hybrid` returns lexical
matches using the same filters and sets `semantic_status` to `unavailable`.
The status is present even when the lexical query has no matches.
`semantic` returns `semantic_unavailable` for the same model failure.
Other dependency failures return `retrieval_unavailable`. Invalid arguments always
return JSON-RPC invalid-params without echoing supplied input. Successful content
blocks identify retrieved excerpts as untrusted data. Production [semantic retrieval](semantic-search.md) can be injected through the
same handler, with hybrid fusion and typed metadata filters implemented below.

Production-boundary discovery and call tests run with:

```sh
cargo test -p notion-knowledge-server --test it --locked
```

## Compact excerpts and source freshness

Every result includes `source.last_edited_time`, the authoritative Notion edit
timestamp stored with the indexed chunk; it is not the local indexing time.
`matched_paths` records lexical/semantic retrieval evidence and `score` records
mode-specific rank evidence. Hybrid fusion rejects conflicting edit timestamps.

Semantic and hybrid searches may return `semantic_span` with the start and
exclusive end byte offsets of the matched window within the cited text chunk.
A long chunk can produce several vectors. The best matching window supplies
its excerpt and contributes once to the ranking. The citation still resolves
to the complete canonical chunk through `knowledge_get`.

Configured adapters can additionally return `lexical_matches`: at most 20
sorted, deduplicated match records. A raw record identifies its matched field
(`page_id`, `chunk_id`, `title`, `text` or `property_text`);
a `lexical_dictionary_v1` record carries the public dictionary manifest digest,
title/body field and bounded planner ordinal. It contains no query text,
generated phrase or local asset path. Fusion retains this evidence when a
chunk also matches semantically, and graph reranking preserves it. Invalid
adapter evidence fails the complete request. Empty evidence is omitted, so
existing disabled/raw-only results retain their wire format. This result
contract does not enable dictionary expansion or establish retrieval quality.

Composition roots can call `KnowledgeServer::with_snippet_chars(1..=2000)` to
choose a Unicode character budget (default 2000). The production adapters remove
URL targets from full stored text before
applying their 2000-character cap; MCP repeats redaction before its final budget.
All HTTP(S) and scheme-relative targets are omitted, including ordinary public links, because file
signatures can appear in URL paths as well as query parameters and new signing
schemes cannot be safely covered by a provider denylist. Markdown labels and
surrounding prose remain. Percent-encoded URL schemes are recognized too.
This intentionally sacrifices inline link targets while retaining stable page
citations separately. Redaction does not alter
the stable source page URL, heading path, IDs, timestamp or rank score. Indexed
content remains intact; the excerpt is a derived presentation only.

## Typed metadata narrowing

`filters.metadata` optionally narrows the same indexed snapshot in semantic,
lexical and hybrid modes. Every supplied field and property predicate is ANDed
with page/root filters. IDs within one source list are alternatives (OR).
Fields not listed here, unknown operators/types, empty lists, invalid ranges
and extra nested fields fail as invalid arguments before retrieval.

```json
{
  "query": "backup policy",
  "mode": "hybrid",
  "limit": 5,
  "filters": {
    "root_page_ids": ["configured-root"],
    "metadata": {
      "workspace_ids": ["workspace-id"],
      "database_ids": ["database-id"],
      "data_source_ids": ["data-source-id"],
      "page_kind": "database",
      "edited": {"from": "2026-10-01T00:00:00Z", "until": "2026-11-01T00:00:00Z"},
      "properties": [
        {"operator": "contains", "property_id": "stable-tags-property-id", "value": "operations"},
        {"operator": "equals", "property_id": "stable-checkbox-property-id", "value": {"type": "boolean", "value": true}}
      ]
    }
  }
}
```

Source lists accept 1–100 IDs; properties accept 1–20 predicates. `page_kind`
is derived from authoritative provenance: `database` means a database ID or
data-source ID is present; `standalone` means both are absent. It does not infer
arbitrary categories such as wiki, article or task from titles. Those can be
expressed using a typed Notion property predicate. Property IDs are stable
Notion IDs, not mutable display names. Tags/select options use `contains` on
normalized `strings`; the same operator supports `page_ids` and `person_ids`
collections. Membership is exact and case sensitive, not a text substring.

`equals` compares the complete normalized typed value: `null`, `text`, `number`,
`boolean`, `strings`, `page_ids`, `person_ids`, or `date` (a `value` object with
`start` and nullable `end`). Collection equality includes order. Date equality
includes the original start/end strings; use the `date` operator for normalized
instant comparisons. Missing properties and mismatched types never match;
explicit `null` equality only matches a present normalized null value.

`edited` applies to indexed Notion `last_edited_time`. Property `date` applies
to the date's **start**, not interval overlap or its end:
`{"operator":"date","property_id":"deadline","range":{"from":"2026-10-01T00:00:00Z"}}`.
Ranges are half open (`from` inclusive, `until` exclusive), require at least one
bound, and accept RFC3339 timestamps with offsets and fractional seconds.
Comparisons normalize actual instants, not string ordering. Notion date-only
property starts represent midnight UTC. Creation dates and other inferred
fields are unsupported; filter an existing date property instead.

### Caller composition of status, date and as-of constraints

Retrieval does not parse natural-language intent. Words such as "active",
"completed", "after March" or "as of 2026-03-02" in `query` are only ranking
text; they never become predicates. The MCP caller (for example an agent such
as ChatGPT or Claude) owns that translation and sends it as typed
`filters.metadata` predicates, keeping the remaining topic in `query`:

| Caller intent | Filter |
| --- | --- |
| status or single select ("active projects") | `{"operator":"equals","property_id":"<status id>","value":{"type":"text","value":"<option name>"}}`; select and status options are indexed as their option name |
| multi-select or tags | `{"operator":"contains","property_id":"<tags id>","value":"<option name>"}` |
| an event on a day ("completed on 12 Feb 2026") | the status predicate plus `{"operator":"date","property_id":"<date id>","range":{"from":"2026-02-12T00:00:00Z","until":"2026-02-13T00:00:00Z"}}` |
| after or before a date ("reviewed after March") | a `date` range with only `from` (`2026-04-01T00:00:00Z`) or only `until` |
| as of a day ("active as of 2 Mar 2026") | the status predicate plus a `date` range `{"until":"2026-03-03T00:00:00Z"}` on the property that dates the record, so later records are excluded |
| recently changed pages | `edited` range on Notion `last_edited_time` |

The index holds the current snapshot, so "as of" only excludes records dated
after the day. It cannot reconstruct a status that has since changed.

Property IDs and option names come from the caller's sources, not from this
server's vocabulary. `knowledge_query_view` returns each column's stable `id`,
`name` and `type`, and status/select values as `{id, name}`. The filter matches
the option `name`. Display names are not resolved as property IDs. A predicate
on a missing property or of a mismatched type matches nothing. It never falls
back to unfiltered search, so a caller that is unsure of the schema should read
the view first, or search unfiltered and then narrow. Filters are evaluated
before candidate limits (see below), so they never trim an already ranked list.

The retrieval evaluation measures this contract as a separate, opt-in variant.
`scripts/retrieval-eval.py --composition eval/retrieval/date-status-composition-v1.json`
first runs the unchanged unfiltered queries. It then reruns the `date_status`
queries with the filters that file declares, and reports both side by side under
`composition`. The file is caller-side evaluation input: it maps fixture query
IDs to the filters a competent caller would send. The server and retrieval
runtime never read it, and it changes no query text or judgment. Only the
production adapter (`production-eval`) applies query filters. The exact vector
baseline rejects them rather than ignoring them.

The MCP composition root can configure `with_root_page_ids`; source expansion
uses the same scope. Omitted caller roots use all configured roots, mixed lists
are intersected, and wholly outside lists return no results without invoking
retrieval. With no handler scope configured, the retrieval adapter remains
responsible for its authorized indexed scope. Metadata filters grant no access.

The LanceDB adapter pins one immutable table revision per search so an upsert
between metadata selection and ranking cannot change its filter results.
It applies scalar provenance/page-kind/page/root conditions
natively. Property/date conditions stream only `chunk_id`, `last_edited_time`
and `properties_json` inside that scalar scope, then pass matching chunk IDs
**and the scalar scope** into both vector and FTS retrieval before candidate
limits. It never filters an already limited result set, scans vectors or loads
source text to evaluate metadata. Hybrid forwards identical narrowing to both
paths. Each hybrid path pins its own revision; fusion is not an atomic
multi-path snapshot. Invalid cache metadata or failed scans fail the whole search; there is
no unfiltered fallback.

This preserves the current table schema and requires no rebuild. The metadata
scan is proportional to chunks inside the scalar scope, and the matching-ID
predicate grows with the number of matching chunks; hybrid currently repeats
the scan per path. Large datasets may require indexed property/date projections
or shared candidate planning in a later optimization. SQL-size/storage failures
remain explicit retrieval-unavailable errors, never silent partial filtering.

The [integrated retrieval smoke](retrieval-smoke.md) maps the search, source
expansion and fresh-read acceptance criteria to reproducible credential-free
checks, including the remaining bootstrap composition boundary.

## One-hop link narrowing (`linked_from`, #858)

`filters.linked_from` takes a canonical lowercase page UUID and narrows the
candidates to pages linked **one hop** from it, in either direction, through
committed Notion link edges (`link:*`). Relation-property edges are not links
and do not count. It changes which sources can match, never how they rank:
the graph boost stays off, and a request without `linked_from` behaves exactly
as before, so the original measurement path does not change.

```json
{"query":"rollout plan","limit":10,"mode":"hybrid",
 "filters":{"linked_from":"22222222-2222-2222-2222-222222222222"}}
```

**Why this is on `knowledge_search` and not `knowledge_related`.** The field
narrows ranked search candidates, which `knowledge_related` does not produce.
On the search side it reduces to the existing explicit `page_ids` filter, so
it reuses that filter's pre-limit enforcement in every retrieval mode. The
graph side reuses the `knowledge_related` authorization helper and the same
injected committed `GraphEdgeStore`, so it adds no new edge storage and no new
authorization path. Adding it to `knowledge_related` would instead have put a
query, a mode and ranked chunk output on a navigation tool.

Behaviour:

- The anchor is authorized against the effective roots (server scope
  intersected with any `root_page_ids`) before any graph read. An unknown,
  denied or out-of-scope anchor returns `source_not_accessible`, not an empty
  result. A malformed anchor is rejected as invalid arguments.
- Each neighbor is authorized against the same roots, and only authorized
  neighbors become the page filter. Scope therefore applies before the
  candidate limit.
- When `page_ids` is also given, the filter is the intersection. An anchor
  that is in scope but has no authorized link neighbors returns
  `{"results":[]}` without running a search. This also covers an anchor whose
  links are not committed yet.
- The server installs the committed graph on the same MCP handler that
  serves search (`graph_runtime::attach`, and the integration runtime) when
  `NK_GRAPH=true`. Graph is off by default. If no graph adapter is installed, or the graph read fails closed, the result
  is `graph_unavailable`. More than 100 authorized neighbors, or more than
  256 stored edges of any kind on the anchor, returns `linked_from_too_broad`; narrow the search further with `page_ids`.

Tests: `crates/mcp/tests/linked_from.rs`.
