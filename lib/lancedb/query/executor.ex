defmodule LanceDB.Query.Executor do
  alias LanceDB.Backend.SchemaCodec
  @moduledoc false
  alias LanceDB.Backend
  alias LanceDB.Query.Plan

  @spec execute(LanceDB.Table.t(), Plan.t(), :execute | LanceDB.Native.query_operation()) ::
          LanceDB.result([map()] | String.t() | LanceDB.ArrowSchema.t())
  def execute(table, plan, operation) do
    context = %{execution_id: make_ref(), operation_id: make_ref()}

    LanceDB.Execution.run(
      if(operation == :execute, do: :query, else: operation),
      fn ->
        do_execute(table, plan, operation, %{
          execution_id: context.execution_id,
          parent_operation_id: context.operation_id
        })
      end,
      Map.put(context, :query_kind, plan.request.kind)
    )
  end

  defp do_execute(table, plan, :execute, _context) do
    Backend.query_all(table, plan)
  end

  defp do_execute(table, plan, operation, _context) do
    case Backend.query_execute(table, plan, operation) do
      {:ok, json} when operation == :schema -> SchemaCodec.decode(json, :arrow)
      result -> result
    end
  end

  @spec open(LanceDB.Table.t(), Plan.t(), pos_integer(), map()) :: LanceDB.result(reference())
  def open(table, plan, batch_size, context \\ %{}) do
    LanceDB.Execution.run(
      :stream_open,
      fn -> Backend.stream_open(table, plan, batch_size) end,
      Map.put(context, :query_kind, plan.request.kind)
    )
  end

  @spec next_batch(reference(), map()) :: LanceDB.result(LanceDB.Batch.t() | nil)
  def next_batch(cursor, context \\ %{}),
    do:
      LanceDB.Execution.run(
        :stream_next_batch,
        fn -> Backend.stream_next_batch(cursor) end,
        context
      )

  @spec close(reference(), map()) :: :ok
  def close(cursor, context \\ %{}),
    do: LanceDB.Execution.run(:stream_close, fn -> Backend.stream_close(cursor) end, context)
end
