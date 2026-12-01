# Implementation notes

[Back to README](../README.md#documentation).

The Rust software development kit (SDK) supplies the database engine. The
native library supplies Natively Implemented Functions (NIFs) to the Erlang
virtual machine (BEAM).

## Internal responsibilities

Module names and local comments describe the implementation. Use these
boundaries when you change the code:

| Module or component | Responsibility |
| --- | --- |
| Public Elixir modules | Check API arguments and create one operation span. |
| `Options` | Share argument checks for names, versions, and metadata. |
| `Execution` | Convert failures to `Error`. Call the operation's decoder for write results. |
| `Backend` and `Native` | Direct static NIF dispatch, handle extraction, request encoding, and resource wrapping. |
| `Query.Definition`, `Controls`, and `Request` | Keep semantic controls, check combinations, and create an execution plan. |
| `Query.Executor` | Execute single-shot queries (`query_all`), diagnostics, and streaming Arrow cursors. |
| `FTS`, `Analyzer`, and `Tokenizer` | Build full-text query clauses and validate analyzer/tokenizer requests. |
| `Creation`, `Write`, `Operations.SchemaEvolution`, and `Ingestion` | Share source consumption, single-batch fast paths, row/batch transport, and writer cleanup. |
| Native `term_codec` | Direct Arrow <-> BEAM term codecs for rows, columnar input/output, literal updates, and `{:binary, bytes}` packed vectors. |
| Native `batch/validation` and `ingestion/worker` | Compile value checks, validate external Arrow batches, and maintain one bounded producer/commit lifecycle. |
| `Schema`, `ArrowSchema`, and native `StorageSchema` | Separate logical definitions, physical output, and checks for stored fields. |
| Native `outcome.rs` and `wire.rs` | Define engine results and encode them for BEAM using pre-interned static atoms. |
| Native compatibility modules | Keep SDK workarounds separate from the public API. |

Public builders reject unknown options. Native code checks record values
against the schema. Native query request decoding can ignore unknown fields.
Keep public option checks in the builders.

Both row/columnar input, literal `Table.update/3` values, and row/columnar output convert directly between BEAM
terms and Arrow `RecordBatch`es/arrays in `term_codec` without JSON text or
hex-encoding round-trips. Direct row, column, and literal decoding validates schema types,
ranges, UTF-8, temporal bounds, unique map keys, and 64-level nesting depth in
one pass, skipping redundant re-validation before sending to the ingestion
worker. Small schema and query control requests use JSON.

A batch slice can keep its parent buffers. The `batch_size` option limits
returned rows. It does not limit memory use. Arrow IPC import and export
allocate memory. Native batch transfer avoids row conversion, and single-batch
`Table.add/3` with `Source.batches([batch])` (as well as each non-empty batch
under `commit: :batch`) commits in a single native round-trip.

For externally supplied Arrow batches (such as IPC imports), the native writer
compiles a validation plan once from its destination schema, checks field
compatibility, and validates reachable Arrow values before sending to the SDK.
Scalar checks operate on physical buffers; recursive checks respect slices and
null parents. Calendar and time bounds share the row-normalization rules.
Map-key canonicalization is separate from recursive traversal. IPC import
remains a structural check, allowing inspection and export of external Arrow
data. Direct output encoding validates reachable Lance JSONB payloads before
the SDK decoder reads them, including IPC imports and existing datasets.

Each snapshot needs a separate SDK table and dataset view. An `Arc` or SDK
table clone shares its view. The shared Tokio runtime executes native
operations. Operations create no process for each table and use no connection
pool.

One-shot reads (including `Query.all/1`) use monitored Tokio tasks. Admission
happens before spawning; operations with deadlines retain one budget across
preparation and execution. Reference-tagged replies preserve the synchronous
Elixir API without retaining a BEAM scheduler, and `query_all` encodes Arrow
result batches directly into the reply's owned BEAM environment. Timeout,
caller death, and caught task panics drop the read future and release its
permit before replying. SDK tasks spawned separately can outlive that future.

All SDK waits run outside BEAM schedulers, including metadata inspection, query
planning and counts, blobs, index construction, maintenance, and writes.
Dirty CPU schedulers decode input and perform synchronous codecs. Blob results
are encoded in an owned environment after I/O; message transfer shares their
binary storage. The SDK's synchronous merge reader bridges to its input stream
only on background blocking threads.

Native dispatch functions with only resource handles and simple controls run on
normal schedulers. Connect/open JSON decoding, row and batch codecs, and bulk
term decoding such as schema metadata maps use dirty CPU schedulers.

Write dispatch supplies validation/not-started metadata for unmarked preparation
failures. Mutation calls and fallible processing after mutation explicitly mark
execution/unknown outcomes, which dispatch preserves. All table mutations check
snapshot mutability before planning or invoking a mutation.

Read cancellation and write completion have different guarantees. Explicit
cursor close waits for cleanup and read slot release. A writer abort sends
an input error and waits for SDK execution. Dropping a write future can
leave SDK tasks running separately. One-shot writes continue after caller death;
their permit stays held until SDK execution settles. Stream preparation transfers
its permit to the writer, and asynchronous index creation transfers it to the job
watcher. Push, finish, abort, and job commands need no additional admission slot.
Cancellation cannot guarantee rollback after final commit starts.

Backfills keep the final batch until successful source EOF. The SDK can stop
reading after it receives the expected row count. Checking EOF prevents a
late input failure from being lost. Empty backfills also check EOF before
committing.

Contract tests check snapshot isolation, schema conversion, source formats,
permit release, errors, and telemetry. Update these tests when an operation
contract changes.

## SDK compatibility

These adapters support LanceDB 0.42.1 and Lance 15.0.0. Review them when you
upgrade the SDK. Remove an adapter only after its regression tests pass
without it. Paths in this table are relative to `native/lancedb_nif/src/`,
except for Elixir builders.

| Adapter | SDK limitation and tests | Condition for removal |
| --- | --- | --- |
| `compat/storage.rs` | Custom vector item properties are lost. Escaped names can change field identity in SQL literal casts. Native schema and value tests, plus schema, evolution, and contract tests cover these cases. | The SDK keeps field properties and converts the selected types safely. |
| `compat/table.rs` | Tag metadata changes can bypass snapshot write protection, and `History.refresh/1` uses the helper to align live handles. History, tag, and branch tests cover this guard. | Every SDK write operation rejects historical handles. |
| `compat/update.rs` | Direct updates of blob columns or collections containing blobs are unsupported. Scalar updates preserve blob payloads. Storage contract tests check rejection before execution and unchanged data and version. | SDK updates accept logical blob write values. |
| `compat/fts.rs` and `analyzer.rs` | JSON indexing can panic on invalid input. SDK token inspection discards deferred tokenizer errors; use its fallible collector with explicit or saved settings. Advanced FTS and tokenizer tests check invalid input, persisted analyzers, and selector errors. | The SDK returns typed errors for invalid input without a panic or silent empty tokens. |
| `compat/ipc.rs` | Arrow IPC schema conversion can panic on malformed metadata. IPC safety tests check missing schema fields, invalid integer widths, and panics during iteration after a valid batch. Import returns an invalid-data error for the entire stream. | Arrow returns typed errors for malformed IPC metadata without a panic. |
| `compat/json.rs` | Lance's JSONB decoder assumes valid UTF-8 and numeric layouts and decodes physical child arrays beneath null parents or outside list/map offsets. Validate borrowed extension payloads before writes and mask unreachable child slots before SDK conversion. Arrow validation tests cover malformed imported payloads. | The SDK supplies a safe, fallible JSONB validator and respects parent validity and offsets during conversion. |
| `compat/statistics.rs` | Typed statistics do not include IVF training loss for individual segments. Native tests check complete, missing, and non-finite values. | Typed SDK statistics supply the same complete loss value. |
| `hybrid.rs` | Hybrid fusion can produce an incorrect schema when only text search returns candidates. Ranking and FTS tests check empty candidate sets. | Native hybrid queries keep matching projections for all empty candidate sets. |
| `projection.rs` | Ordering can need columns that projection hides. Constant expressions also need physical input. Projection and ranking tests cover these cases. | The SDK planner handles these projections directly. |
| `diagnostics.rs` | Query analysis can ignore result stream errors. Diagnostics tests check execution failures. | SDK analysis returns all result stream failures. |
| `fts.rs` and Elixir FTS builders | Multi-match serialization does not include the operator. Default column selection misses negative leaves. FTS and tokenizer tests cover these cases. | SDK queries keep operators and select every leaf safely. |
| `value.rs` | Nested literals need array functions and explicit child casts. Struct literals cannot target required children. Nested update tests check exact values and unsupported errors. | Native literal updates keep types, names, nullability, and timestamps directly. |
| `cloning.rs` | The SDK loses storage overrides when opening a clone, and Lance's `Dataset::shallow_clone` commits with the source dataset's object store instead of resolving the destination store. Native, branch, and S3 clone tests check cross-bucket target stores and saved connection options. | SDK cloning commits to the target store and keeps the connection configuration. |
| `creation.rs` and `table_open.rs` | Local SDK connections discard inherited storage options for remote locations. S3 tests cover creation formats, empty tables, and overrides. | Local connections keep inherited options for all location overrides. |
| `query/vector_input.rs` and `compat/vector_query.rs` | SDK 0.42's `VectorQuery::add_query_vector` rejects non-Float32 vectors and batch planning panics for typed float16/float64 input. Substitute the exact typed query arrays at plan time and plan non-float32 batches as independent typed searches; keep shared scans for float32. Vector tests cover float16/float64 precision, uint8 Hamming, offsets, streams, hybrid, and diagnostics. | SDK vector and batch planning preserve every stored vector element type without coercion or a panic. |
| `ingestion/worker.rs` and bulk readers | Cancellation needs an input error and a wait for execution. Repeated input requests after EOF must still return EOF. Backfills must await source EOF. Native worker and ingestion tests cover these cases. | The SDK guarantees cancellation without separate commits and equivalent source termination. |

FTS boost subtraction, phrase positions, and explicit fuzzy distance follow
SDK behavior. Blob query results stay descriptors. Callers must fetch
payload bytes explicitly, even if an SDK upgrade changes descriptor storage.
