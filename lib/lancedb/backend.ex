defmodule LanceDB.Backend do
  @moduledoc false
  alias LanceDB.Backend.WriteCodec
  alias LanceDB.{Batch, Blob, Connection, Job, Native, Table}

  @type result(value) :: Native.result(value)
  @type write_output :: Native.counts_output() | Native.version_output() | Table.t()

  # Blobs
  @spec blob_columns(Table.t()) :: result([String.t()])
  def blob_columns(%Table{resource: t}), do: Native.blob_columns(t)

  @spec fetch_blobs(Table.t(), String.t(), [non_neg_integer()]) :: result([binary() | nil])
  def fetch_blobs(%Table{resource: t}, column, row_ids),
    do: Native.fetch_blobs(t, column, row_ids)

  @spec fetch_blob_ranges(Table.t(), String.t(), [Blob.request()]) :: result([binary() | nil])
  def fetch_blob_ranges(%Table{resource: t}, column, requests),
    do: Native.fetch_blob_ranges(t, column, requests)

  @spec fetch_blob_files(Table.t(), String.t(), [non_neg_integer()]) :: result([Blob.t() | nil])
  def fetch_blob_files(%Table{resource: t}, column, row_ids) do
    with {:ok, resources} <- Native.fetch_blob_files(t, column, row_ids) do
      {:ok,
       Enum.map(resources, fn
         nil -> nil
         r -> %Blob{resource: r}
       end)}
    end
  end

  @spec blob_read(Blob.t(), non_neg_integer() | nil) :: result(binary())
  def blob_read(%Blob{resource: b}, length), do: Native.blob_read(b, length)

  @spec blob_read_ranges(Blob.t(), [Blob.byte_range()]) :: result([binary()])
  def blob_read_ranges(%Blob{resource: b}, ranges), do: Native.blob_read_ranges(b, ranges)

  @spec blob_seek(Blob.t(), non_neg_integer()) :: result(:ok)
  def blob_seek(%Blob{resource: b}, offset), do: Native.blob_seek(b, offset)

  @spec blob_tell(Blob.t()) :: result(non_neg_integer())
  def blob_tell(%Blob{resource: b}), do: Native.blob_tell(b)

  @spec blob_close(Blob.t()) :: result(:ok)
  def blob_close(%Blob{resource: b}), do: Native.blob_close(b)

  @spec blob_is_closed(Blob.t()) :: boolean()
  def blob_is_closed(%Blob{resource: b}), do: Native.blob_is_closed(b)

  @spec blob_size(Blob.t()) :: non_neg_integer()
  def blob_size(%Blob{resource: b}), do: Native.blob_size(b)

  @spec blob_info(Blob.t()) :: String.t()
  def blob_info(%Blob{resource: b}), do: Native.blob_info(b)

  # Jobs & indexes
  @spec create_index(Table.t(), String.t(), LanceDB.Index.Definition.t()) :: result(:created)
  def create_index(%Table{resource: t}, column, options),
    do: Native.create_index(t, column, JSON.encode!(options.options))

  @spec create_index_async(Table.t(), String.t(), LanceDB.Index.Definition.t()) :: result(Job.t())
  def create_index_async(%Table{resource: t}, column, options) do
    with {:ok, r} <- Native.create_index_async(t, column, JSON.encode!(options.options)),
         do: {:ok, %Job{resource: r}}
  end

  @spec job_status(Job.t()) :: result(String.t())
  def job_status(%Job{resource: j}), do: Native.job_status(j)

  @spec job_wait(Job.t(), non_neg_integer() | nil) :: result(:created)
  def job_wait(%Job{resource: j}, timeout), do: Native.job_wait(j, timeout)

  @spec job_cancel(Job.t()) :: result(:ok)
  def job_cancel(%Job{resource: j}), do: Native.job_cancel(j)

  @spec list_indices(Table.t()) :: result(String.t())
  def list_indices(%Table{resource: t}), do: Native.list_indices(t)

  @spec table_stats(Table.t()) :: result(String.t())
  def table_stats(%Table{resource: t}), do: Native.table_stats(t)

  @spec cache_stats(Table.t()) :: result(String.t())
  def cache_stats(%Table{resource: t}), do: Native.cache_stats(t)

  @spec index_stats(Table.t(), String.t()) :: result(String.t())
  def index_stats(%Table{resource: t}, name), do: Native.index_stats(t, name)

  @spec index_readiness(Table.t(), [String.t()], pos_integer()) :: result([String.t()])
  def index_readiness(%Table{resource: t}, names, timeout),
    do: Native.index_readiness(t, names, timeout)

  @spec drop_index(Table.t(), String.t()) :: result(:dropped)
  def drop_index(%Table{resource: t}, name), do: Native.drop_index(t, name)

  @spec prewarm_index(Table.t(), String.t()) :: result(:prewarmed)
  def prewarm_index(%Table{resource: t}, name), do: Native.prewarm_index(t, name)

  # Connections & tables
  @spec connect(String.t(), %{String.t() => String.t()}, map()) :: result(Connection.t())
  def connect(uri, storage_options, options) do
    with {:ok, r} <- Native.connect(uri, storage_options, JSON.encode!(options)),
         do: {:ok, %Connection{resource: r}}
  end

  @spec table_names(Connection.t(), String.t() | nil, pos_integer() | nil) :: result([String.t()])
  def table_names(%Connection{resource: c}, start_after, limit),
    do: Native.table_names(c, start_after, limit)

  @spec open_table(Connection.t(), String.t(), map()) :: result(Table.t())
  def open_table(%Connection{resource: c}, name, options) do
    with {:ok, r} <- Native.open_table(c, name, JSON.encode!(options)),
         do: {:ok, %Table{resource: r}}
  end

  @spec drop_table(Connection.t(), String.t()) :: result(:dropped)
  def drop_table(%Connection{resource: c}, name), do: Native.drop_table(c, name)

  @spec table_uri(Table.t()) :: result(String.t())
  def table_uri(%Table{resource: t}), do: Native.table_uri(t)

  @spec clone_table(Connection.t(), String.t(), String.t(), pos_integer() | nil, String.t() | nil) ::
          result(Table.t())
  def clone_table(%Connection{resource: c}, name, source_uri, version, tag) do
    with {:ok, r} <- Native.clone_table(c, name, source_uri, version, tag),
         do: {:ok, %Table{resource: r}}
  end

  # Ingestion & writes
  @spec create_stream_open(
          Connection.t(),
          String.t(),
          String.t(),
          %{String.t() => String.t()},
          map()
        ) :: result(reference())
  def create_stream_open(%Connection{resource: c}, name, schema, metadata, options),
    do: Native.create_stream_open(c, name, schema, metadata, WriteCodec.encode(options))

  @spec merge_stream_open(Table.t(), [String.t()], map()) :: result(reference())
  def merge_stream_open(%Table{resource: t}, keys, options),
    do: Native.merge_stream_open(t, keys, JSON.encode!(options))

  @spec columns_stream_open(Table.t(), String.t(), pos_integer() | nil) :: result(reference())
  def columns_stream_open(%Table{resource: t}, schema, version),
    do: Native.columns_stream_open(t, schema, version)

  @spec ingest_open(Table.t(), map(), {pid(), term()} | nil) :: result(reference())
  def ingest_open(%Table{resource: t}, options, progress),
    do: Native.ingest_open(t, WriteCodec.encode(options), progress)

  @spec ingest_add_batch(Table.t(), Batch.t(), map(), {pid(), term()} | nil) ::
          result(write_output())
  def ingest_add_batch(%Table{resource: t}, %Batch{resource: b}, options, progress),
    do: Native.ingest_add_batch(t, b, WriteCodec.encode(options), progress)

  @spec ingest_push(reference(), [map()]) :: result(:ok)
  def ingest_push(writer, records), do: Native.ingest_push(writer, records)

  @spec ingest_push_batch(reference(), Batch.t()) :: result(:ok)
  def ingest_push_batch(writer, %Batch{resource: b}), do: Native.ingest_push_batch(writer, b)

  @spec ingest_finish(reference()) :: result(write_output())
  def ingest_finish(writer) do
    case Native.ingest_finish(writer) do
      {:ok, {:table, r}} -> {:ok, %Table{resource: r}}
      other -> other
    end
  end

  @spec ingest_abort(reference()) :: result(:ok)
  def ingest_abort(writer), do: Native.ingest_abort(writer)

  @spec delete_rows_result(Table.t(), String.t()) :: result(Native.counts_output())
  def delete_rows_result(%Table{resource: t}, predicate),
    do: Native.delete_rows_result(t, predicate)

  @spec update_rows(
          Table.t(),
          [{String.t(), {:literal, term()} | {:sql, String.t()}}],
          String.t() | nil
        ) ::
          result(Native.counts_output())
  def update_rows(%Table{resource: t}, changes, filter),
    do: Native.update_rows(t, changes, filter)

  # Queries & streaming cursors
  @spec count_rows(Table.t(), String.t() | nil) :: result(non_neg_integer())
  def count_rows(%Table{resource: t}, filter), do: Native.count_rows(t, filter)

  @spec query_all(Table.t(), LanceDB.Query.Plan.t()) :: result([map()])
  def query_all(%Table{resource: t}, request),
    do: Native.query_all(t, JSON.encode!(request.request))

  @spec query_execute(Table.t(), LanceDB.Query.Plan.t(), Native.query_operation()) ::
          result(String.t())
  def query_execute(%Table{resource: t}, request, operation),
    do: Native.query_execute(t, JSON.encode!(request.request), operation)

  @spec stream_open(Table.t(), LanceDB.Query.Plan.t(), pos_integer()) :: result(reference())
  def stream_open(%Table{resource: t}, request, batch_size),
    do: Native.stream_open(t, JSON.encode!(request.request), batch_size)

  @spec stream_next_batch(reference()) :: result(Batch.t() | nil)
  def stream_next_batch(cursor) do
    case Native.stream_next_batch(cursor) do
      {:ok, nil} -> {:ok, nil}
      {:ok, r} -> {:ok, %Batch{resource: r}}
      error -> error
    end
  end

  @spec stream_close(reference()) :: :ok
  def stream_close(cursor), do: Native.stream_close(cursor)

  # Batches & Arrow IPC
  @spec batch_rows(Batch.t()) :: result([map()])
  def batch_rows(%Batch{resource: b}), do: Native.batch_rows(b)

  @spec batch_columns(Batch.t(), boolean()) :: result(%{String.t() => [term()]})
  def batch_columns(%Batch{resource: b}, packed_vectors),
    do: Native.batch_columns(b, packed_vectors)

  @spec batch_size(Batch.t()) :: non_neg_integer()
  def batch_size(%Batch{resource: b}), do: Native.batch_size(b)

  @spec batch_schema(Batch.t()) :: String.t()
  def batch_schema(%Batch{resource: b}), do: Native.batch_schema(b)

  @spec batch_to_ipc(Batch.t()) :: result(binary())
  def batch_to_ipc(%Batch{resource: b}), do: Native.batch_to_ipc(b)

  @spec batch_from_ipc(binary()) :: result([Batch.t()])
  def batch_from_ipc(bytes) do
    with {:ok, resources} <- Native.batch_from_ipc(bytes),
         do: {:ok, Enum.map(resources, &%Batch{resource: &1})}
  end

  @spec batch_from_terms([map()], String.t(), %{String.t() => String.t()}) :: result(Batch.t())
  def batch_from_terms(records, schema_json, metadata) do
    with {:ok, r} <- Native.batch_from_terms(records, schema_json, metadata),
         do: {:ok, %Batch{resource: r}}
  end

  @spec batch_from_columns(map(), String.t(), %{String.t() => String.t()}) :: result(Batch.t())
  def batch_from_columns(columns, schema_json, metadata) do
    with {:ok, r} <- Native.batch_from_columns(columns, schema_json, metadata),
         do: {:ok, %Batch{resource: r}}
  end

  @spec batch_infer([map()]) :: result(Batch.t())
  def batch_infer(rows) do
    with {:ok, r} <- Native.batch_infer(rows), do: {:ok, %Batch{resource: r}}
  end

  @spec schema_validate(String.t()) :: result(:ok)
  def schema_validate(schema), do: Native.schema_validate(schema)

  # Schema, metadata & evolution
  @spec get_schema_json(Table.t()) :: result(String.t())
  def get_schema_json(%Table{resource: t}), do: Native.get_schema_json(t)

  @spec add_columns(Table.t(), [{String.t(), String.t()}]) :: result(Native.version_output())
  def add_columns(%Table{resource: t}, expressions), do: Native.add_columns(t, expressions)

  @spec alter_columns(Table.t(), [map()]) :: result(Native.version_output())
  def alter_columns(%Table{resource: t}, changes),
    do: Native.alter_columns(t, JSON.encode!(changes))

  @spec drop_columns(Table.t(), [String.t()]) :: result(Native.version_output())
  def drop_columns(%Table{resource: t}, columns), do: Native.drop_columns(t, columns)

  @spec schema_metadata(Table.t()) :: result(String.t())
  def schema_metadata(%Table{resource: t}), do: Native.schema_metadata(t)

  @spec set_unenforced_primary_key(Table.t(), String.t()) :: result(Native.version_output())
  def set_unenforced_primary_key(%Table{resource: t}, column),
    do: Native.set_unenforced_primary_key(t, column)

  @spec update_schema_metadata(Table.t(), %{String.t() => String.t() | nil}, boolean()) ::
          result(Native.version_output())
  def update_schema_metadata(%Table{resource: t}, changes, replace),
    do: Native.update_schema_metadata(t, changes, replace)

  @spec update_field_metadata(Table.t(), String.t(), %{String.t() => String.t() | nil}, boolean()) ::
          result(Native.version_output())
  def update_field_metadata(%Table{resource: t}, path, changes, replace),
    do: Native.update_field_metadata(t, path, changes, replace)

  # Maintenance
  @spec optimize(Table.t()) :: result(String.t())
  def optimize(%Table{resource: t}), do: Native.optimize(t)

  @spec optimize_indices(Table.t(), map()) :: result(:optimized)
  def optimize_indices(%Table{resource: t}, options),
    do: Native.optimize_indices(t, JSON.encode!(options))

  @spec compact_files(Table.t(), map()) :: result(String.t())
  def compact_files(%Table{resource: t}, options),
    do: Native.compact_files(t, JSON.encode!(options))

  @spec cleanup_old_versions(Table.t(), map()) :: result(String.t())
  def cleanup_old_versions(%Table{resource: t}, options),
    do: Native.cleanup_old_versions(t, JSON.encode!(options))

  @spec uses_v2_manifest_paths(Table.t()) :: result(boolean())
  def uses_v2_manifest_paths(%Table{resource: t}), do: Native.uses_v2_manifest_paths(t)

  @spec migrate_manifest_paths_v2(Table.t()) :: result(:migrated)
  def migrate_manifest_paths_v2(%Table{resource: t}), do: Native.migrate_manifest_paths_v2(t)

  # FTS analyzers
  @spec tokenize(String.t(), map()) :: result(String.t())
  def tokenize(text, analyzer), do: Native.tokenize(text, JSON.encode!(analyzer))

  @spec tokenize_table(Table.t(), String.t(), String.t(), String.t()) :: result(String.t())
  def tokenize_table(%Table{resource: t}, text, selector, name),
    do: Native.tokenize_table(t, text, selector, name)

  # History, tags & branches
  @spec list_tags(Table.t()) :: result(String.t())
  def list_tags(%Table{resource: t}), do: Native.list_tags(t)

  @spec tag_version(Table.t(), String.t()) :: result(pos_integer())
  def tag_version(%Table{resource: t}, name), do: Native.tag_version(t, name)

  @spec tag_action(Table.t(), String.t(), String.t(), pos_integer() | nil) ::
          result(:created | :updated | :deleted)
  def tag_action(%Table{resource: t}, action, name, version),
    do: Native.tag_action(t, action, name, version)

  @spec table_version(Table.t()) :: result(pos_integer())
  def table_version(%Table{resource: t}), do: Native.table_version(t)

  @spec list_versions(Table.t()) :: result(String.t())
  def list_versions(%Table{resource: t}), do: Native.list_versions(t)

  @spec snapshot_table(Table.t(), pos_integer() | nil, String.t() | nil) :: result(Table.t())
  def snapshot_table(%Table{resource: t}, version, tag) do
    with {:ok, r} <- Native.snapshot_table(t, version, tag), do: {:ok, %Table{resource: r}}
  end

  @spec refresh_table(Table.t()) :: result(pos_integer())
  def refresh_table(%Table{resource: t}), do: Native.refresh_table(t)

  @spec restore_version(Table.t(), pos_integer()) :: result(Native.version_output())
  def restore_version(%Table{resource: t}, version), do: Native.restore_version(t, version)

  @spec create_branch(Table.t(), String.t(), map()) :: result(Table.t())
  def create_branch(%Table{resource: t}, name, source) do
    with {:ok, r} <- Native.create_branch(t, name, JSON.encode!(source)),
         do: {:ok, %Table{resource: r}}
  end

  @spec checkout_branch(Table.t(), String.t(), pos_integer() | nil) :: result(Table.t())
  def checkout_branch(%Table{resource: t}, name, version) do
    with {:ok, r} <- Native.checkout_branch(t, name, version), do: {:ok, %Table{resource: r}}
  end

  @spec list_branches(Table.t()) :: result(String.t())
  def list_branches(%Table{resource: t}), do: Native.list_branches(t)

  @spec current_branch(Table.t()) :: result(String.t())
  def current_branch(%Table{resource: t}), do: Native.current_branch(t)

  @spec delete_branch(Table.t(), String.t()) :: result(:deleted)
  def delete_branch(%Table{resource: t}, name), do: Native.delete_branch(t, name)

  # Execution limits & metrics
  @spec execution_limits(pos_integer(), pos_integer()) :: result(:ok)
  def execution_limits(reads, writes), do: Native.execution_limits(reads, writes)

  @spec metrics_enable() :: result(boolean())
  def metrics_enable, do: Native.metrics_enable()

  @spec metrics_catalog() :: String.t()
  def metrics_catalog, do: Native.metrics_catalog()

  @spec metrics_snapshot() :: String.t()
  def metrics_snapshot, do: Native.metrics_snapshot()
end
