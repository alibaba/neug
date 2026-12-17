# TEXT index: implementation design (incomplete)

Status: engineering proposal for #1295. No TEXT index is implemented by this
document. Dynamic prefix RANGE acceleration is already available via #1307.

## Public behavior

Introduce a separate single-property `TEXT` index for string properties.
Allow RANGE and TEXT on the same property. Prefer RANGE for equality, IN and
STARTS WITH; use TEXT for ENDS WITH and CONTAINS. With TEXT alone, all five
predicates can use TEXT candidates. Retain the complete original predicate
for exact verification in every mode.

Proposed DDL: `CREATE INDEX doc_text ON Doc USING TEXT (uri)
WITH (ngram_size = 3, scan_threshold = 10000)`. Validate a positive integral
gram size and an unsigned candidate budget. These names/defaults are proposed,
not accepted syntax. Persist the chosen gram size with the index; reopening
must not silently switch tokenization versions or options.

## Terms and candidates

Decode valid UTF-8 into Unicode scalar boundaries. Emit distinct overlapping
n-grams, retaining original bytes, without case folding, normalization,
punctuation filtering or stopwords. For a value shorter than n codepoints,
store its complete value as a term, including the empty string. Deduplicate
terms per index ID before inserting into the ART.

Reuse the ART's existing string encoding: pass raw gram strings to its Value
adapter rather than constructing unescaped keys. Embedded zero and one bytes
must round-trip. A posting contains the framework index ID, not a transient
VID; the existing accessor and query visibility filter map it to live rows.

For a query of at least n codepoints, intersect postings for every distinct
gram. For short equality, look up the complete-value term. For IN, union and
deduplicate candidates from each non-NULL value. For short STARTS WITH,
ENDS WITH and CONTAINS, use an eligible RANGE prefix path or scan with the
original predicate; a short complete-value posting cannot enumerate matches
inside longer values.

An empty substring/prefix/suffix must scan, since it matches every non-NULL
string. NULL patterns yield no matches. Do not freeze parameter terms in a
query-text-cached plan. Evaluate terms on every execution, including each IN
member. Discard partial candidates whenever a search budget is exceeded.

Postings may be bounded conservatively: if a required posting exceeds its
budget, abandon the TEXT search and scan. Do not intersect a truncated posting
and treat its result as complete, even when the final intersection would have
been selective. A future cursor/intersection optimization may avoid this
conservative fallback without changing completeness.

`abcXbcd` must be a candidate for `CONTAINS 'abcd'`, then fail the residual.
The same residual requirement applies to exact equality and anchored modes:
the index stores neither offsets nor the full value of long strings.

## Byte-string completeness

Cypher predicates compare byte strings, while the proposed terms use Unicode
codepoints. Invalid UTF-8 in stored strings must not simply be omitted: a
stored value consisting of an invalid byte followed by `abcd` still contains
the valid query `abcd` under byte-string semantics.

The first implementation must either reject such values under an explicitly
approved new column contract, or retain visibility-aware invalid-value
candidates and union them into every applicable search, or conservatively
scan whenever the index snapshot contains an invalid value. Rejecting values
would change existing caller expectations; scanning is the compatibility
baseline. An invalid query pattern also requires byte-semantic scan fallback.
Any fallback metadata must itself support COW, rollback and recovery.

Existing FTS ranking queries are not a substitute for a complete candidate
source. Reusing an FTS tokenizer requires proving matching tokenization and
handling of short strings, NUL bytes, literal punctuation and query escaping.
The proposed raw ART postings avoid coupling this core index to the optional
FTS extension. No measured FTS equivalence is claimed here.

## Interfaces and lifecycle

- Storage: a separate `TextIndex : StorageIndex`, registered through the
  module factory, owns the gram ART and its immutable tokenization metadata.
  Reuse shared index ID mapping and existing table mutation notifications.
- Catalog/DDL: register TEXT and its column/option validation without changing
  RANGE storage or imposing gram maintenance on existing RANGE indexes.
- Planning: add TEXT eligibility after the existing RANGE choices for the
  three preferred modes. A separate TEXT scan descriptor carries the original
  search mode and runtime value expression; do not reinterpret ordinary RANGE
  bounds as substring searches.
- Execution: bind values per execution, retrieve complete candidates, apply
  query snapshot visibility, and evaluate the original predicate before any
  LIMIT/top-k truncation. Fallback executes the complete original predicate.
- Persistence: checkpoint the ART, accessor reference, gram size and fallback
  metadata together. Rebind columns after clone/open. WAL replay must rebuild
  the same distinct terms and metadata as ordinary mutation maintenance.
- Concurrency: insert-only transactions share the index; all internal mutable
  state must obey StorageIndex's concurrency contract. Updates must detach
  the writer's structures without modifying resources held by old snapshots.
  Failed inserts remove visibility through the accessor; stale postings must
  never become visible candidates for an unrelated new row.

Candidate statistics report pre-residual upper bounds separately from actual
matches. Do not expose posting length as exact predicate cardinality. The
execution budget is a safety bound, not a cost model.

## Required evidence before completion

Compare complete sorted results with scans for all five modes, literal and
runtime values, IN duplicates/NULL, empty and short patterns, mixed case,
multibyte codepoints, malformed UTF-8, NUL/one bytes and punctuation. Cover
repeated grams, the noncontiguous false-positive example, budget boundaries,
RANGE/TEXT coexistence, rollback, concurrent inserts, pinned readers,
checkpoint and WAL reopen, and index-drop plan invalidation.

Benchmark 64/256/1024-byte URIs with explicit VARCHAR widths, varied Unicode
content and selectivity, short/empty queries, scan and RANGE controls, filtered
vector retrieval, build time, memory and transactional write overhead. Check
full results before timing. Do not infer TEXT costs from #1307's RANGE data.

The remaining implementation changes the catalog/DDL, logical and physical
query contracts, and the multi-structure storage lifecycle together. This
draft records those integration boundaries for maintainer architecture review;
it is not a working index or an implementation-ready completion handoff.
