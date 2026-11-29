defmodule LanceDB.Batch do
  alias LanceDB.Backend.SchemaCodec

  @moduledoc """
  An immutable native Arrow record batch. Batches may be shared between processes.

  `LanceDB.Query.stream_batches/2` and `LanceDB.Table.add/3` with `LanceDB.Source.batches/2` transfer compatible batches without row
  serialization. Conversion to Elixir maps is explicit through `to_rows/1` or columnar `to_columns/2`.
  Retaining a batch retains its Arrow buffers, including buffers shared by slices.

  IPC import checks Arrow structure and preserves external values. Writing a
  batch also checks the destination schema and logical value constraints,
  including finite floats, temporal ranges, decimal precision and non-null
  vector elements, without converting the batch to Elixir rows.
  """
  alias LanceDB.{Backend, Schema}
  @enforce_keys [:resource]
  defstruct [:resource]
  @opaque t :: %__MODULE__{resource: reference()}

  @doc """
  Encodes rows against an explicit schema.

  Vector columns accept either lists of numbers or `{:binary, bytes}` tuples with
  packed native-endian buffers (`<<f32-native, ...>>` for `:float32`,
  `<<f64-native, ...>>` for `:float64`, `<<f16-native, ...>>` for `:float16`, or
  raw bytes for `:uint8`).
  """
  @spec from_rows([map()], Schema.t()) :: LanceDB.result(t())
  def from_rows(rows, %Schema{} = schema) do
    LanceDB.Execution.run(:batch_from_rows, fn ->
      Backend.batch_from_terms(rows, SchemaCodec.encode!(schema), schema.metadata)
    end)
  end

  @doc """
  Encodes a columnar map (`%{column => [values]}`) against an explicit schema
  without allocating per-row Elixir maps.

  Every schema column must be present with the same row count. Vector columns
  accept either a list of vectors (lists or `{:binary, bytes}` tuples, with
  `nil` for nullable rows) or a single flat `{:binary, contiguous_bytes}` tuple
  containing `num_rows * dim` native-endian elements (for example
  `{:binary, Nx.to_binary(tensor_2d)}`).
  """
  @spec from_columns(map(), Schema.t()) :: LanceDB.result(t())
  def from_columns(columns, %Schema{} = schema) do
    LanceDB.Execution.run(:batch_from_columns, fn ->
      Backend.batch_from_columns(columns, SchemaCodec.encode!(schema), schema.metadata)
    end)
  end

  @doc "Converts the batch into string-keyed Elixir row maps."
  @spec to_rows(t()) :: LanceDB.result([map()])
  def to_rows(%__MODULE__{} = batch) do
    LanceDB.Execution.run(:batch_rows, fn -> Backend.batch_rows(batch) end)
  end

  @doc """
  Converts the batch into a columnar map (`%{column_name => [values]}`).

  Pass `packed_vectors: true` to emit each non-null vector element (including
  vectors nested inside lists and structs, such as multivectors) as a packed
  native-endian binary (`<<...>>`) instead of a list of numbers, suitable for
  zero-copy ingestion into `Nx.from_binary/2`. To re-insert packed vectors
  through `from_columns/2` or `from_rows/2`, wrap each vector (or a concatenated
  non-null column buffer) in a `{:binary, bytes}` tuple.
  """
  @spec to_columns(t(), keyword()) :: LanceDB.result(%{String.t() => [term()]})
  def to_columns(%__MODULE__{} = batch, opts \\ []) do
    opts = Keyword.validate!(opts, packed_vectors: false)
    packed_vectors = Keyword.fetch!(opts, :packed_vectors)

    if not is_boolean(packed_vectors) do
      raise ArgumentError, "packed_vectors must be a boolean"
    end

    LanceDB.Execution.run(:batch_columns, fn ->
      Backend.batch_columns(batch, packed_vectors)
    end)
  end

  @doc "Returns the number of rows without converting the batch."
  @spec size(t()) :: non_neg_integer()
  def size(%__MODULE__{} = batch), do: Backend.batch_size(batch)
  @doc "Returns the physical ArrowSchema; convert explicitly before table creation."
  @spec schema(t()) :: LanceDB.result(LanceDB.ArrowSchema.t())
  def schema(%__MODULE__{} = batch) do
    LanceDB.Execution.run(:batch_schema, fn ->
      case batch |> Backend.batch_schema() |> SchemaCodec.decode(:arrow) do
        {:ok, schema} ->
          {:ok, schema}

        {:error, reason} ->
          {:error,
           %LanceDB.Error{
             kind: :invalid_data,
             message: "Could not decode batch Arrow schema: #{inspect(reason)}",
             details: %{reason: reason}
           }}
      end
    end)
  end

  @doc "Exports one batch as a standard Arrow IPC stream binary."
  @spec to_ipc(t()) :: LanceDB.result(binary())
  def to_ipc(%__MODULE__{} = batch),
    do: LanceDB.Execution.run(:batch_to_ipc, fn -> Backend.batch_to_ipc(batch) end)

  @doc "Imports every batch in an Arrow IPC stream binary; input is materialized in memory."
  @spec from_ipc(binary()) :: LanceDB.result([t()])
  def from_ipc(binary) when is_binary(binary),
    do: LanceDB.Execution.run(:batch_from_ipc, fn -> Backend.batch_from_ipc(binary) end)
end
