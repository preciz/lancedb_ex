# Changelog

## Unreleased

*Pending a new precompiled native build before release.*

### Added

- Add `LanceDB.History.refresh/1` to refresh a live table handle in place to
  the latest version on its branch (bypassing `:read_consistency_interval_ms`)
  while preserving session caches and rejecting pinned snapshot handles.

### Changed

- Upgrade embedded LanceDB SDK to `0.42.1`, Lance to `15.0.0`, Arrow to `59`
  (`59.3.3`), and DataFusion to `55.3.0`:
  - Hybrid RRF now uses 1-based ranks (`1 / (rrf_k + rank)` starting at rank 1).
  - `Query.take_row_ids/3` now preserves requested row-ID order and repeats
    duplicate IDs for found rows.
  - Full-text searches with `order_by` now sort all matching documents before
    applying offset and limit.
  - NGram scalar indexes now accelerate `ILIKE` and simplified case-insensitive
    `regexp_like` filters with usable trigrams.
  - Tightening nullability via `SchemaEvolution.alter_columns/2` (`nullable: false`)
    rejects uncompacted soft-deleted rows that still store physical nulls until
    compacted with `materialize_deletions: true, materialize_deletions_threshold: 0.0`.
  - RabitQ (`:ivf_rq`) default `:num_bits` is now `5`, and HNSW search-time `ef`
    defaults to `max(1.5 * k, 256)`.
- Decode `Table.update/3` literal values directly via `term_codec`, adding
  support for `{:binary, bytes}` packed vectors in literal updates.
- Remove obsolete Lance 14 workarounds (`compat/fts.rs` JSON unwind wrapper and
  redundant `diagnostics.rs` panic boundary) and delegate shallow-clone commits
  to Lance 15's `Dataset::shallow_clone`.

## 0.7.0

### Removed (Breaking)

- Remove write support for Lance's obsolete `"legacy"` (`0.1`) storage format.
  `data_storage_version` now accepts only `:stable`, `:next`, `"2.0"`, `"2.1"`,
  `"2.2"`, and `"2.3"` (`"legacy"` raises `ArgumentError`). Legacy storage
  version overrides in `storage_options` and writes into externally opened
  `0.1` tables return `{:error, %LanceDB.Error{kind: :unsupported}}`; existing
  `0.1` tables remain readable.

### Fixed

- Preserve destination table schema metadata when overwriting via single-batch
  `Table.add(table, Source.batches([batch]), mode: :overwrite)`.
- Guard float-narrowing `SchemaEvolution.alter_columns/2` casts (such as
  `float64 -> float32`/`float16`, `float32 -> float16`, wide integer/decimal to
  `float16`, and nested container casts) against overflowing finite values to
  non-finite `Infinity` before committing.
- Capture `History.restore/2` commit versions directly from the restore
  transaction rather than re-reading branch HEAD, preventing races with
  concurrent writers.
- Decode `lance.json` columns to `arrow.json` UTF-8 consistently on typed
  `float16`/`float64` vector queries so `Query.schema/1`,
  `Query.stream_batches/2`, and hybrid fusion agree.
- Allow `:large_string` (`LargeUtf8`) join keys in `Table.upsert/3` and
  `Table.merge/3`.
- Preserve row count when a final query projection has zero output columns
  (for example hybrid search with `columns: [:_rowid]`, `with_row_id: false`,
  and `disable_scoring_autoprojection: true`).

## 0.6.0

### Added

- Direct Arrow <-> BEAM term codecs (`term_codec`) eliminating JSON text and
  hex-encoding round-trips on both reads and writes, and eliminating redundant
  validation passes for BEAM-built batches.
- Single-shot `Query.all/1` fast path (`query_all` NIF) encoding results
  directly into the reply's owned BEAM environment in one native round-trip,
  and single-shot `Table.add/3` fast path (`ingest_add_batch`) for single-batch
  `commit: :once` and per-batch `commit: :batch` writes, plus skip unnecessary
  `ingest_abort` after successful `ingest_finish` and increase streaming writer
  channel capacity to 4.
- Columnar `LanceDB.Batch.to_columns/2` (with optional `packed_vectors: true`
  emitting native-endian vector binaries), its companion
  `LanceDB.Batch.from_columns/2` (supporting per-row or flat contiguous
  `{:binary, bytes}` vector columns such as 2D `Nx` tensors), and
  `{:binary, bytes}` packed native-endian vector input across
  `Batch.from_rows/2`, `Batch.from_columns/2`, explicit-schema row writes
  (`Connection.create_table/4`, `Table.add/3`, `Table.upsert/3`, `Table.merge/3`,
  and column backfills), and vector/batch/multivector/hybrid/Hamming queries.
- Paired throughput benchmark (`benchmarks/throughput.exs`) documenting 10×–106×
  batch codec speedups, 12.8× `Query.all/1` (100 rows) speedup, and 7.8×
  row-write speedup versus `v0.5.1`.

### Changed

- Upgrade to LanceDB SDK 0.41.0 and Lance 14.0.2 (Arrow 58.4.0, Rustls 0.23.46)
  and bump the Rust toolchain to `1.100.1`. Remove the obsolete `remote` Cargo
  feature workaround (upstream #4142 fixed) and the `compat/ngram.rs` SQL rewrite
  workaround (fixed in Lance 14.0.2). Support 0.41.0's 4-field blob storage
  layout alongside legacy 2-field tables.
- Simplify the internal native/backend NIF dispatch layer to direct static calls
  (removing `apply/3` indirection), retire the legacy Elixir record-staging
  module, and use pre-interned static atoms in `wire.rs`.

### Fixed

- Reject nulls on writes targeting Lance `"legacy"` (`0.1`) storage format where
  the v1 plain encoder would otherwise silently replace nulls with zero/false
  values, preserving prior rows and table versions.
- Support non-Latin-1 UTF-8 atom keys across row, columnar, struct, Arrow map,
  and JSON object inputs, including duplicate-key collision detection.
- Keep read admission permits and caller-death cancellation active through
  `Query.all/1` row conversion before releasing and delivering replies.
- Encode Arrow `Null` output columns (such as `select: [value: "NULL"]`) as
  `nil`, propagate `packed_vectors: true` into nested list and struct vector
  columns, and quote nested field paths properly in singleton `batch_search/3`
  projections.

### Removed (Breaking)

- Remove upstream-experimental SQL computed columns and refresh jobs
  (`SchemaEvolution.add_computed_columns/2`, `Table.write_schema/1`,
  `Table.refresh_column/2`, `Table.refresh_column_async/2`,
  `LanceDB.RefreshResult`), which LanceDB 0.41.0 moved behind its
  `experimental-functions` feature.
- Remove bespoke non-SDK features to align strictly with LanceDB's core SDK:
  `LanceDB.TableCache`, `LanceDB.FTS.prepare/2-3` / `LanceDB.FTS.Prepared`,
  custom Elixir hybrid reranker callbacks (`LanceDB.Reranker`, `:reranker`,
  `:normalize` — native RRF via `:rrf_k` remains), and legacy capability-gating
  test probes.

### Migration from 0.5.1

- **`TableCache`**: Retain a `LanceDB.Connection` (configured with
  `:index_cache_size_bytes` and `:metadata_cache_size_bytes`) in your
  application state, open tables with `Connection.open_table/3`, and warm
  indexes explicitly with `Index.prewarm/2`.
- **`FTS.prepare/2-3`**: Tokenize text with `Tokenizer.tokenize/2-3` and compose
  clauses with `FTS.match/2` and `FTS.boolean/1`.
- **Custom hybrid rerankers (`:reranker` / `:normalize`)**: Use native RRF via
  `:rrf_k`, or run `Query.search/3` and `Query.full_text_search/3` with
  `with_row_id: true` and fuse results in Elixir.
- **SQL computed columns**: Use `SchemaEvolution.add_columns/2` or
  `SchemaEvolution.backfill_columns/3` for materialized derived columns and
  `Table.schema/1` for table schemas.

## 0.5.1

- Update the native dependency lock to Rustls 0.23.46 and `quinn-proto` 0.11.19,
  incorporating their published security fixes without changing LanceDB 0.40.0
  or Lance 13.0.0. Replace yanked ChaCha20 0.10.1 with 0.10.2. Rebuild all
  supported native targets with these dependencies.
- Check RustSec advisories in source CI and before native artifact builds or
  verification, and check Hex dependency advisories in source CI. Known
  vulnerabilities and yanked crates fail these checks; upstream maintenance
  notices remain visible.

This release includes the features prepared for 0.5.0. The 0.5.0 candidate
was tagged but was not published to Hex; its tag remains unchanged.

- Add list-element full-text indexes and match/phrase queries with public nested
  field paths. Preserve `_doc_index` through projections, streams and schema
  inspection, propagate granularity through prepared queries, support saved
  analyzer lookup beneath lists, and reject element hits in hybrid fusion.
- Add SQL computed-column declarations, explicit refresh and typed refresh jobs.
  Use writable-only input schemas for row and Arrow ingestion, merges and upserts;
  expose `Table.write_schema/1`, preserve declaration and freshness metadata, and
  guard SDK overwrite and nested-metadata cases that would invalidate declarations
  or later refreshes. Index jobs retain their existing result contract.
- Add the boolean `:disable_scoring_autoprojection` query option to omit automatic
  distance, full-text, and hybrid relevance scores while preserving explicitly
  selected scores, internal reranker inputs, row IDs, and batch query indexes.
- Add `Table.set_unenforced_primary_key/2` for persisted single-column key
  declarations, using SDK type, nullability, immutability and concurrent-commit
  checks. Preserve installed key markers when replacing user field metadata.
- Add explicit `:bloom_filter` scalar indexes for equality, membership, and null
  filters, with per-filter row counts, false-positive targets, and the existing
  synchronous, asynchronous, and maintenance APIs.
- Add explicit `:ngram` indexes for substring, `LIKE`, and supported regular-expression
  filters on string and large-string columns, with the existing index lifecycle
  and asynchronous creation APIs. Preserve matches for untokenizable Unicode,
  punctuation, and computed substring patterns despite the pinned SDK's index
  fallback bug.
- Add explicit `:zonemap` scalar indexes with synchronous and asynchronous
  creation, reusable definitions, and empty-index creation via `train: false`.

The LanceDB SDK remains at 0.40.0 and Lance at 13.0.0. This release selects new
verified native binaries for Linux x86_64, Linux ARM64, and Apple Silicon macOS
containing these features. Normal installation downloads the selected binary
without compiling Rust.

### Breaking changes

- Reserve `_doc_index` as a computed projection alias for list-element FTS
  metadata. Rename any existing `select:` alias using this name.

## 0.4.0

- Clarify table cache success and structured error return values, including
  background warming failures, saturation, missing entries, and invalidation.
- Document pipeable query builders, explicit expression literals, reusable index
  definitions, blob column discovery, and batch construction and inspection.
- Return structured `LanceDB.Error` values from `Batch.schema/1` on JSON decoding
  failures, retaining the decoder reason and emitting a completed operation span.
- Correct cursor close and native batch-pull typespecs to match their synchronous
  return values and asynchronous acknowledgements.
- Reject snapshot mutations before planning or execution, and consistently report
  native write validation versus execution boundaries, including index, tag,
  branch, maintenance, clone and table deletion failures.
- Enforce cursor ownership before returning cached terminal results. Let blob
  cursor inspection proceed without read admission, and check closed empty blob
  handles during lazy stream enumeration.
- Run native dispatch on normal schedulers while keeping synchronous JSON and
  bulk term decoding on dirty CPU schedulers. Verify the new native operation
  contracts in source builds and against every packaged candidate binary.
- Distinguish malformed Arrow descriptions from unsupported conversions, and
  report returned conversion errors as completed operation spans.
- Validate connection and backfill arguments inside operation spans, raising
  `ArgumentError` consistently for invalid inputs.
- Preserve structured database failures during backfills, source consumption
  and cleanup without replacing primary errors or confirmed write progress.
- Preserve stream error operation labels during cursor opening, batch pulling,
  and row conversion.
- Expose `TableCache.connection/2` for shared connection access, including empty
  databases. Share supervised setup with fetch/warming requests and bound waiting
  callers through existing request limits without consuming table capacity.
- Add `Maintenance.optimize/1` for the standard SDK compaction, seven-day cleanup,
  and index optimization sequence. Return compaction and cleanup statistics under
  one native write-admission permit.
- Add reusable FTS query preparation using explicit or saved index analyzers.
  Preserve original spellings alongside distinct analyzed terms, build exact
  and fuzzy alternatives per term, and support length-based typo distances,
  exact numeric terms, scoring boosts, and input limits. Initially supports
  plain text with the simple tokenizer. Existing string-based matches retain
  their behavior.
- Validate imported Arrow batches at the shared writer boundary, covering finite
  floats, temporal ranges, decimal precision, nullability, vector elements,
  map keys, blob inputs and JSONB payloads. Compile checks once per writer and
  inspect only reachable values without row conversion. Guard JSONB row decoding
  through the same traversal.
- Isolate fresh consumer verification from inherited Mix environment, target,
  project, build and dependency paths so custom maintainer settings cannot
  redirect the temporary project's compilation or release.
- Gate FTS preparation and standard optimization checks on native
  support. Run Arrow value-validation regressions in source builds and explicitly
  include them for every packaged candidate native binary.
- Initialize the shared native runtime with Rust's standard `LazyLock`, removing
  the native crate's direct `lazy_static` dependency.
- Remove redundant table-name and source-schema normalization, unused formatter
  and package-ignore entries, and obsolete `merge_insert` advice in write errors.
  Error messages now point to `Table.upsert` and `Table.merge`.

### Breaking changes

- Native Arrow batch writes reject values that violate the logical schema,
  including inputs previously accepted by some write paths. Invalid values are
  rejected before the batch reaches the SDK; earlier confirmed `commit: :batch`
  commits remain. Review external Arrow producers against the schema's value
  constraints before upgrading.
- JSONB row conversion rejects malformed payloads before invoking the SDK
  decoder, returning an invalid-data error instead of passing corrupt data to it.

## 0.3.0

- Upgrade to LanceDB SDK 0.40.0 and Lance 13.0.0. Enable the SDK's
  `remote` feature to work around its upstream job compilation bug.
- Add Apple Silicon macOS support with precompiled binaries and anonymous
  production consumer validation. Require macOS 15 or later.
- Support nested struct field casts, Unicode fuzzy prefixes, and JSON fuzzy
  values while preserving exact JSON paths/types, removing the
  corresponding Lance 10 compatibility guards. New tables default to file format
  2.2; blob tables require explicit stable row IDs when IDs must survive compaction.
- Preserve tokenizer errors with the SDK's fallible collector for both explicit
  and saved analyzers. Query analysis now reports malformed JSON query input
  through SDK errors instead of tokenizer panics.
- Token positions start at the first retained term. N-gram analysis now disables
  stemming and stop-word removal by default, retaining explicit filter overrides.
- Phrase queries scan unindexed current rows unless `fast_search: true` is used.
  Blob reads at EOF retain positions beyond EOF instead of clamping them to the file size.
- Permit null parents with required struct children and scalar updates on blob
  tables. Continue rejecting direct blob-column updates before execution.
- Offset retrieval retains duplicate occurrences. Multivector cosine distance
  sums the closest-document cosine distance for each query vector.
- Preserve typed float16/float64 batch searches through independent query plans
  to avoid the SDK's float32 downcast panic. Float32 batches use its shared scan.
- Separate source CI from native artifact validation. Verify selected binaries
  on manifest updates and release tags, and require both tag workflows to pass
  before publishing a package.
- Restore native runtime libraries after source CI cache hits by forcing package
  compilation in both source and MinIO jobs while retaining Cargo's build cache.
- Give unnamed table caches distinct supervisor child IDs.
- Count pending requests separately from finished warming records, retain bounded
  status history, and evaluate admission after prospective eviction without
  discarding entries on rejection.
- Document that each stream cursor belongs to the process that begins enumeration.
- Complete message-based native waits for storage reads and writes, query
  planning and counts, blobs, index operations, maintenance, and writer
  backpressure and cleanup. Reads cancel on caller death; writes retain admission
  until SDK settlement. Public synchronous return values remain unchanged.

### Breaking changes

- New blob tables no longer enable stable row IDs automatically. Use
  `enable_stable_row_ids: true` when retaining row IDs across compaction.
- `Query.take_offsets/3` now repeats rows for duplicate offsets. Deduplicate
  input offsets explicitly when one result per offset is required.
- Multivector cosine distances now sum each query vector's minimum cosine
  distance to the document. Review thresholds based on the old score scale.
- Token positions begin at the first retained term. N-gram analyzers disable
  stemming and stop-word removal by default; set these filters explicitly to
  retain the previous analyzer behavior.
- Phrase searches include unindexed current rows by default. Use
  `fast_search: true` to search only indexed rows.
- Blob seeks and reads retain positions beyond EOF rather than clamping them
  to the payload length.

## 0.2.0

- Add opt-in, application-supervised `LanceDB.TableCache`: shared table opens,
  retained sessions, bounded background multi-index warming, LRU/idle eviction,
  explicit invalidation, status and telemetry. Track table version and index UUID
  so changed indexes can be warmed again; discard stale task results.
- Move blocking table/index inspection, index prewarming and deletion, and table
  listing/deletion to dirty I/O schedulers so storage waits leave dirty CPU
  schedulers available.
- Normalize native metrics recorder installation failures to `LanceDB.Error`,
  matching `Telemetry.enable_native_metrics/0`'s documented return type.
- Add typespecs for every public library function, checked by a regression test.
- Reject stale selected native builds in CI before compilation, requiring matching
  immutable build and checksum manifests for committed native changes.
- Extend anonymous package and production-release checks with supervised caching,
  background warming of two FTS indexes, and query reuse of warmed caches.
- Remove the obsolete pre-release migration guide.

This release selects new verified native binaries for Linux x86_64 and ARM64.
LanceDB SDK 0.37.1 and platform requirements are unchanged.

### Breaking changes

- Remove redundant `t/0` aliases from `LanceDB.Branch`, `LanceDB.History`,
  `LanceDB.Maintenance`, `LanceDB.Metadata`, and `LanceDB.SchemaEvolution`.
  Use `t:LanceDB.Table.t/0` for table handles.

## 0.1.1

- Add `LanceDB.Table.cache_stats/1` for the handle's actual session: index and
  metadata cache usage, entries, hits, and misses, without a global recorder.
  Capacity is unavailable in the pinned SDK and is reported as `nil`.
- Add optional `:timeout_ms` to connect and table opening. Native work runs on
  Tokio, yields BEAM schedulers, and releases read admission on cooperative
  timeout or caller death. One deadline covers the entire native operation.
- Accept `:index_cache_size_bytes` and `:metadata_cache_size_bytes` during
  initial connection setup, avoiding the extra SDK connection needed by
  per-open budgets. Separate connections have independent sessions; tables
  using one connection share its budgets. Existing per-open isolation remains.
- Document actual session sharing, cancellation limits, and reproducible
  local/MinIO connect and open benchmarks.

Requires the new native build selected in this release. Normal installation
downloads its verified Linux x86_64 or ARM64 binary without compiling Rust.
LanceDB SDK 0.37.1 and platform requirements are unchanged.

## 0.1.0

Initial public release of LanceDB for Elixir, using LanceDB Rust SDK 0.37.1.

- Local and S3-compatible storage, with explicit schemas and nested data types.
- Vector, batch vector, multivector, full-text, and hybrid queries, plus filters,
  projections, streaming, and direct row retrieval.
- Scalar, vector, and full-text indexes; streaming writes, updates, merges, and
  schema evolution.
- Table history, tags, branches, clones, metadata, blobs, and maintenance.
- Structured errors, execution deadlines, telemetry, and asynchronous native jobs.
- Precompiled Linux x86_64 and ARM64 NIFs with immutable build IDs and verified
  checksums. Normal installation does not require Rust.

Requires Elixir 1.20 or later in the 1.x series. Linux x86_64 requires glibc
2.35 or later; Linux ARM64 requires glibc 2.39 or later.
