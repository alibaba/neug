# Skipping redundant edge CSR normalization after COPY

## Problem and invariant

Persistent COPY inserts edges with timestamp zero and finalizes its target tables
before publishing an incremental checkpoint. Scanning both CSRs is redundant for
an unsorted table containing only batch-loaded edges. However, a COPY target can
inherit ordinary writes or tombstones from an earlier transaction or checkpoint.
The table being dirty for persistence does not establish whether CSR normalization
is needed: the two states have different lifetimes.

Each edge table therefore owns an atomic `csr_needs_compaction` flag. False means
both CSRs are known to have no pending ordinary timestamps or tombstones. True is
conservative: normalization may be redundant, but skipping it is unsafe. This is
independent of the graph's dirty tracker and its incremental checkpoint inventory.

## State transitions and concurrency

| Operation | Result |
| --- | --- |
| Initialize empty table | Clean |
| Timestamp-zero batch append (either overload) | Preserve prior state |
| Ordinary add through EdgeTable or EdgeTableView | Set pending before mutation |
| Property update, delete, batch delete | Set pending before mutation |
| Install externally supplied CSR | Set pending (unknown provenance) |
| Clone, move, assignment, swap | Carry state with the CSR pair |
| Successful Compact of both directions, including any required sorting | Clean |
| Failed mutation or normalization | Do not clear pending state |

The flag is atomic because ordinary insert transactions may run concurrently
through EdgeTableView. Views borrow the flag just as they borrow the table index
and CSRs; rebuilding views retains the existing storage lifecycle contract. Relaxed
atomic access suffices: it is bookkeeping, not publication of CSR contents.
Checkpoint maintenance and COPY workspace finalization already exclude concurrent
writers to the table being normalized. No scan, background task, or new lock is
introduced. A failed ordinary operation can cause an extra scan, never an unsafe
skip. Rollback discards private COW state under the existing transaction protocol.
Tracking costs one atomic flag per table and a constant-time store per ordinary
mutation. The clean unsorted case avoids both existing vertex/adjacency scans;
the pending and sorted cases retain their previous scan complexity.

## Decision and persistence

`Compact` returns before either CSR compact call only when the flag is false and
the caller has no neighbor sort key. Sort-key tables always compact and sort,
including after another timestamp-zero append. Existing callers and signatures
remain unchanged. Rebuilding property storage conservatively retains pending
state; this optimization does not introduce property-row vacuuming.

The existing flat manifest scalar map stores one optional field per edge triplet:
`EdgeTable::ScalarKey(src, edge, dst, "csr_needs_compaction")`, with `0` meaning
clean and `1` meaning pending. This is an additive format-v2 field. Disassembly
writes it with the CSR modules. Incremental module reuse writes the live flag,
including any conservative fallback inferred when opening an older checkpoint.
Opening restores the flag after installing the CSR pair, so installation's
unknown-provenance marking cannot override persisted state.

If the scalar is absent, a nonzero manifest base timestamp **or checkpoint
generation** means pending. The generation check also covers migrated v1
checkpoints, whose importer supplies no base timestamp. Only an initial legacy
checkpoint with both values zero can start clean. Thus an older nonzero checkpoint
never becomes clean merely because its next write is COPY.
New checkpoints record the decision explicitly, even when reusing old modules.
Old readers ignore the additive scalar and continue their unconditional scans;
no migration or manifest version bump is required.

## Verification

Storage tests count real compact and sort calls in both CSR directions, verify
that ordinary writes force normalization, and verify timestamps become zero.
An injected failure in the incoming scan verifies that a partially completed
compaction keeps the table pending until both scans successfully complete.
They exercise clean and pending state through COW clone, move, swap, serialized
manifest round trips, module reuse, reopening, and absent-field legacy manifests
for bundled and unbundled edge properties.
An additional legacy test covers a nonzero checkpoint generation with zero base
timestamp, as produced by v1 migration.

The database integration test uses direct CSV COPY through Connection, without a
bulk-load Session. It loads edges, reopens, performs ordinary add/update/delete,
seals those mutations by copying an unrelated vertex table, seals again to reuse
the edge modules, and reopens. COPY then appends to the edge table, which must
normalize its inherited writes and tombstones. Exact endpoints, property values,
and reverse traversal aggregates are checked before and after the final reopen.
The test runs for bundled and unbundled properties. No wall-clock threshold is
used: call counts prove elimination of both redundant scans deterministically.
