defmodule LanceDB.Native do
  @moduledoc false

  @type error :: %{kind: atom(), message: String.t(), details: map()}
  @type result(value) :: {:ok, value} | {:error, error()}
  @type counts_output :: {:write, %{atom() => non_neg_integer() | nil}}
  @type version_output :: {:version, pos_integer() | nil}
  @type write_output :: counts_output() | version_output() | {:table, reference()}
  @type query_operation :: :explain | :explain_verbose | :analyze | :schema
  @type progress_target :: {pid(), term()}

  build_file = Path.expand("../../native-build.exs", __DIR__)
  @external_resource build_file
  force_build = System.get_env("LANCEDB_BUILD") in ["1", "true"]

  if force_build do
    # Rustler 0.38 runs unlocked metadata/rustc commands. Resolve the complete
    # workspace with --locked first, and track inputs outside the crate directory.
    workspace_manifest = Path.expand("../../Cargo.toml", __DIR__)
    workspace_lock = Path.expand("../../Cargo.lock", __DIR__)
    @external_resource workspace_manifest
    @external_resource workspace_lock

    case System.cmd("cargo", ["metadata", "--locked", "--format-version=1"],
           cd: Path.dirname(workspace_manifest),
           stderr_to_stdout: true
         ) do
      {_, 0} ->
        :ok

      {output, _} ->
        raise "LanceDB maintainer build requires a current committed Cargo.lock:\n#{output}"
    end
  end

  build =
    if File.exists?(build_file) do
      {build, _binding} = Code.eval_file(build_file)
      build
    else
      if not force_build do
        raise "LanceDB native-build.exs is missing. Use a checkout with a trusted native build manifest."
      end

      %{id: "0.0.0", default_url: ""}
    end

  if not force_build do
    revision = Map.get(build, :source_revision)

    if not (is_binary(revision) and Regex.match?(~r/\A[0-9a-f]{40}\z/, revision)) or
         Map.get(build, :id) != "0.0.0+#{revision}" do
      raise "LanceDB native build ID must be 0.0.0+<full-source-revision> matching source_revision. Invalid or dev versions never opt into Rust compilation."
    end
  end

  environment_url = System.get_env("LANCEDB_NIF_BASE_URL")
  configured_url = Application.compile_env(:lancedb_ex, :nif_base_url, :default)

  base_url =
    environment_url ||
      if(configured_url == :default, do: build.default_url, else: configured_url)

  global_force_build =
    Application.compile_env(
      :rustler_precompiled,
      :force_build_all,
      System.get_env("RUSTLER_PRECOMPILED_FORCE_BUILD_ALL") in ["1", "true"]
    )

  if global_force_build and not force_build do
    raise "LanceDB source builds require explicit maintainer opt-in: LANCEDB_BUILD=true."
  end

  if not force_build and base_url in [nil, ""] do
    raise """
    LanceDB requires a precompiled NIF artifact URL. Set LANCEDB_NIF_BASE_URL or
    configure :lancedb_ex, :nif_base_url. Missing configuration does not trigger a
    source build. Maintainers can explicitly build with LANCEDB_BUILD=true.
    """
  end

  checksum_file = Path.expand("../../checksum-Elixir.LanceDB.Native.exs", __DIR__)
  @external_resource checksum_file

  if not force_build and not File.exists?(checksum_file) do
    raise "LanceDB trusted checksum manifest is missing. Use a complete native build checkout; installation never generates checksums or compiles Rust."
  end

  use RustlerPrecompiled,
    otp_app: :lancedb_ex,
    crate: "lancedb_nif",
    version: build.id,
    base_url: base_url,
    force_build: force_build,
    nif_versions: ["2.15"],
    targets: ~w(
      x86_64-unknown-linux-gnu
      aarch64-unknown-linux-gnu
      aarch64-apple-darwin
    )

  # Async NIFs: generates both the reference-awaiting wrapper (`name/N`, using a
  # direct static call with no `apply/3`) and the NIF stub (`name/(N+1)`), each
  # with its exact `@spec`.
  async_nifs = [
    # Connection & tables
    quote(
      do: connect(String.t(), %{String.t() => String.t()}, String.t()) :: result(reference())
    ),
    quote(
      do: table_names(reference(), String.t() | nil, pos_integer() | nil) :: result([String.t()])
    ),
    quote(do: open_table(reference(), String.t(), String.t()) :: result(reference())),
    quote(do: drop_table(reference(), String.t()) :: result(:dropped)),
    quote(do: table_uri(reference()) :: result(String.t())),
    quote(
      do:
        clone_table(reference(), String.t(), String.t(), pos_integer() | nil, String.t() | nil) ::
          result(reference())
    ),
    # Queries & streaming cursors
    quote(do: query_all(reference(), String.t()) :: result([map()])),
    quote(do: query_execute(reference(), String.t(), query_operation()) :: result(String.t())),
    quote(do: count_rows(reference(), String.t() | nil) :: result(non_neg_integer())),
    {quote(do: stream_next_batch(reference()) :: result(reference() | nil)),
     quote(do: result(:ok | reference() | nil))},
    {quote(do: stream_close(reference()) :: :ok), quote(do: :ok | {:ok, :ok})},
    # Ingestion & writes
    quote(
      do:
        create_stream_open(
          reference(),
          String.t(),
          String.t(),
          %{String.t() => String.t()},
          String.t()
        ) :: result(reference())
    ),
    quote(do: merge_stream_open(reference(), [String.t()], String.t()) :: result(reference())),
    quote(
      do: columns_stream_open(reference(), String.t(), pos_integer() | nil) :: result(reference())
    ),
    quote(
      do: ingest_open(reference(), String.t(), progress_target() | nil) :: result(reference())
    ),
    quote(
      do:
        ingest_add_batch(reference(), reference(), String.t(), progress_target() | nil) ::
          result(write_output())
    ),
    quote(do: ingest_push(reference(), [map()]) :: result(:ok)),
    quote(do: ingest_push_batch(reference(), reference()) :: result(:ok)),
    quote(do: ingest_finish(reference()) :: result(write_output())),
    quote(do: ingest_abort(reference()) :: result(:ok)),
    quote(do: delete_rows_result(reference(), String.t()) :: result(counts_output())),
    quote(
      do:
        update_rows(
          reference(),
          [{String.t(), {:literal, term()} | {:sql, String.t()}}],
          String.t() | nil
        ) :: result(counts_output())
    ),
    # Schema, metadata & evolution
    quote(do: get_schema_json(reference()) :: result(String.t())),
    quote(do: add_columns(reference(), [{String.t(), String.t()}]) :: result(version_output())),
    quote(do: alter_columns(reference(), String.t()) :: result(version_output())),
    quote(do: drop_columns(reference(), [String.t()]) :: result(version_output())),
    quote(do: schema_metadata(reference()) :: result(String.t())),
    quote(do: set_unenforced_primary_key(reference(), String.t()) :: result(version_output())),
    quote(
      do:
        update_schema_metadata(reference(), %{String.t() => String.t() | nil}, boolean()) ::
          result(version_output())
    ),
    quote(
      do:
        update_field_metadata(
          reference(),
          String.t(),
          %{String.t() => String.t() | nil},
          boolean()
        ) :: result(version_output())
    ),
    # Indexes & jobs
    quote(do: create_index(reference(), String.t(), String.t()) :: result(:created)),
    quote(do: create_index_async(reference(), String.t(), String.t()) :: result(reference())),
    quote(do: list_indices(reference()) :: result(String.t())),
    quote(do: table_stats(reference()) :: result(String.t())),
    quote(do: cache_stats(reference()) :: result(String.t())),
    quote(do: index_stats(reference(), String.t()) :: result(String.t())),
    quote(do: index_readiness(reference(), [String.t()], pos_integer()) :: result([String.t()])),
    quote(do: drop_index(reference(), String.t()) :: result(:dropped)),
    quote(do: prewarm_index(reference(), String.t()) :: result(:prewarmed)),
    quote(do: job_status(reference()) :: result(String.t())),
    quote(do: job_wait(reference(), non_neg_integer() | nil) :: result(:created)),
    quote(do: job_cancel(reference()) :: result(:ok)),
    # Maintenance
    quote(do: optimize(reference()) :: result(String.t())),
    quote(do: optimize_indices(reference(), String.t()) :: result(:optimized)),
    quote(do: compact_files(reference(), String.t()) :: result(String.t())),
    quote(do: cleanup_old_versions(reference(), String.t()) :: result(String.t())),
    quote(do: uses_v2_manifest_paths(reference()) :: result(boolean())),
    quote(do: migrate_manifest_paths_v2(reference()) :: result(:migrated)),
    # FTS analyzers
    quote(
      do: tokenize_table(reference(), String.t(), String.t(), String.t()) :: result(String.t())
    ),
    # History, tags & branches
    quote(do: list_tags(reference()) :: result(String.t())),
    quote(do: tag_version(reference(), String.t()) :: result(pos_integer())),
    quote(
      do:
        tag_action(reference(), String.t(), String.t(), pos_integer() | nil) ::
          result(:created | :updated | :deleted)
    ),
    quote(do: table_version(reference()) :: result(pos_integer())),
    quote(do: list_versions(reference()) :: result(String.t())),
    quote(
      do:
        snapshot_table(reference(), pos_integer() | nil, String.t() | nil) :: result(reference())
    ),
    quote(do: refresh_table(reference()) :: result(pos_integer())),
    quote(do: restore_version(reference(), pos_integer()) :: result(version_output())),
    quote(do: create_branch(reference(), String.t(), String.t()) :: result(reference())),
    quote(
      do: checkout_branch(reference(), String.t(), pos_integer() | nil) :: result(reference())
    ),
    quote(do: list_branches(reference()) :: result(String.t())),
    quote(do: delete_branch(reference(), String.t()) :: result(:deleted)),
    # Blobs
    quote(do: blob_columns(reference()) :: result([String.t()])),
    quote(
      do: fetch_blobs(reference(), String.t(), [non_neg_integer()]) :: result([binary() | nil])
    ),
    quote(
      do:
        fetch_blob_ranges(reference(), String.t(), [LanceDB.Blob.request()]) ::
          result([binary() | nil])
    ),
    quote(
      do:
        fetch_blob_files(reference(), String.t(), [non_neg_integer()]) ::
          result([reference() | nil])
    ),
    quote(do: blob_read(reference(), non_neg_integer() | nil) :: result(binary())),
    quote(do: blob_read_ranges(reference(), [LanceDB.Blob.byte_range()]) :: result([binary()])),
    quote(do: blob_seek(reference(), non_neg_integer()) :: result(:ok)),
    quote(do: blob_tell(reference()) :: result(non_neg_integer())),
    quote(do: blob_close(reference()) :: result(:ok)),
    quote(do: blob_is_closed(reference()) :: boolean())
  ]

  for entry <- async_nifs do
    {spec, stub_return} =
      case entry do
        {spec, stub_return} -> {spec, stub_return}
        spec -> {spec, quote(do: result(:ok))}
      end

    {:"::", _, [{name, _, arg_types}, return_type]} = spec
    arg_types = arg_types || []
    vars = Macro.generate_arguments(length(arg_types), __MODULE__)
    ignored = Enum.map(vars, fn {v, meta, ctx} -> {:"_#{v}", meta, ctx} end)

    @spec unquote(name)(unquote_splicing(arg_types)) :: unquote(return_type)
    def unquote(name)(unquote_splicing(vars)) do
      reference = make_ref()

      case unquote(name)(unquote_splicing(vars), reference) do
        {:ok, :ok} ->
          receive do
            {^reference, result} -> result
          end

        error ->
          error
      end
    end

    @spec unquote(name)(unquote_splicing(arg_types), reference()) :: unquote(stub_return)
    def unquote(name)(unquote_splicing(ignored), _reference),
      do: :erlang.nif_error(:nif_not_loaded)
  end

  # Synchronous / DirtyCpu NIF stubs
  sync_nifs = [
    quote(do: stream_open(reference(), String.t(), pos_integer()) :: result(reference())),
    quote(do: batch_rows(reference()) :: result([map()])),
    quote(do: batch_columns(reference(), boolean()) :: result(%{String.t() => [term()]})),
    quote(do: batch_size(reference()) :: non_neg_integer()),
    quote(do: batch_schema(reference()) :: String.t()),
    quote(do: batch_to_ipc(reference()) :: result(binary())),
    quote(do: batch_from_ipc(binary()) :: result([reference()])),
    quote(
      do:
        batch_from_terms([map()], String.t(), %{String.t() => String.t()}) :: result(reference())
    ),
    quote(
      do:
        batch_from_columns(map(), String.t(), %{String.t() => String.t()}) :: result(reference())
    ),
    quote(do: batch_infer([map()]) :: result(reference())),
    quote(do: schema_validate(String.t()) :: result(:ok)),
    quote(do: tokenize(String.t(), String.t()) :: result(String.t())),
    quote(do: current_branch(reference()) :: result(String.t())),
    quote(do: blob_size(reference()) :: non_neg_integer()),
    quote(do: blob_info(reference()) :: String.t()),
    quote(do: execution_limits(pos_integer(), pos_integer()) :: result(:ok)),
    quote(do: metrics_enable() :: result(boolean())),
    quote(do: metrics_catalog() :: String.t()),
    quote(do: metrics_snapshot() :: String.t())
  ]

  for {:"::", _, [{name, _, arg_types}, return_type]} <- sync_nifs do
    arg_types = arg_types || []

    ignored =
      Macro.generate_arguments(length(arg_types), __MODULE__)
      |> Enum.map(fn {v, meta, ctx} -> {:"_#{v}", meta, ctx} end)

    @spec unquote(name)(unquote_splicing(arg_types)) :: unquote(return_type)
    def unquote(name)(unquote_splicing(ignored)), do: :erlang.nif_error(:nif_not_loaded)
  end
end
