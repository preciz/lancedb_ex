defmodule LanceDB.Ingestion do
  @moduledoc false
  alias LanceDB.Backend
  alias LanceDB.{Batch, Error, WriteResult}
  alias LanceDB.Ingestion.{Plan, Source}

  @spec add(LanceDB.Table.t(), [map()] | LanceDB.Source.t(), keyword()) ::
          {:ok, WriteResult.t()} | {:error, map() | Error.t() | String.t()}
  def add(table, input, opts) do
    source = LanceDB.Source.coerce(input)
    plan = Plan.new(opts)

    with :ok <- LanceDB.Source.check_schema(table, source) do
      dispatch_add(table, source, plan)
    end
  end

  defp dispatch_add(
         table,
         %LanceDB.Source{kind: :batches, data: [%Batch{} = batch]} = source,
         %{
           commit: :once
         } = plan
       ) do
    if Batch.size(batch) > 0 or plan.mode == :overwrite,
      do: add_single_batch(table, batch, plan),
      else: add_once(table, LanceDB.Source.chunks(source), plan)
  end

  defp dispatch_add(table, source, %{commit: :once} = plan),
    do: add_once(table, LanceDB.Source.chunks(source), plan)

  defp dispatch_add(table, source, %{commit: :batch} = plan),
    do: commit_batches(table, LanceDB.Source.chunks(source), plan)

  defp execute_batch(table, %Batch{} = batch, plan) do
    if Batch.size(batch) > 0 or plan.mode == :overwrite,
      do: add_single_batch(table, batch, plan),
      else: add_once(table, [batch], plan)
  end

  defp execute_batch(table, batch, plan), do: add_once(table, [batch], plan)

  defp add_single_batch(table, batch, plan) do
    case Backend.ingest_add_batch(table, batch, plan.options, plan.progress) do
      {:ok, result} -> {:ok, %{WriteResult.counts(result, :add) | commits: 1}}
      {:error, reason} -> {:error, %{inserted: 0, reason: reason}}
    end
  end

  defp commit_batches(table, batches, options) do
    reduce_batches(batches, {:ok, %WriteResult{inserted: 0, commits: 0}}, fn item, {:ok, total} ->
      outcome =
        case item do
          {:ok, batch} -> execute_batch(table, batch, options)
          {:error, reason} -> {:error, reason}
        end

      case outcome do
        {:ok, result} ->
          {:cont,
           {:ok,
            %{
              total
              | inserted: total.inserted + result.inserted,
                version: result.version || total.version,
                commits: total.commits + result.commits
            }}}

        {:error, reason} ->
          {:halt,
           {:error,
            %{
              inserted: total.inserted,
              version: total.version,
              commits: total.commits,
              reason: reason
            }}}
      end
    end)
  end

  defp add_once(table, batches, options) do
    case Backend.ingest_open(table, options.options, options.progress) do
      {:ok, writer} -> run_writer(writer, batches, options.mode)
      {:error, reason} -> {:error, %{inserted: 0, reason: reason}}
    end
  end

  @spec run_operation((-> Backend.result(reference())), Enumerable.t()) ::
          Backend.result(Backend.write_output()) | {:error, map() | Error.t() | String.t()}
  def run_operation(open, batches) do
    case open.() do
      {:ok, writer} -> run_writer(writer, batches, :operation)
      error -> error
    end
  end

  defp run_writer(writer, batches, mode) do
    result =
      try do
        reduce_batches(batches, {:ok, 0}, &push_batch(writer, &1, &2))
      rescue
        exception ->
          Backend.ingest_abort(writer)
          reraise exception, __STACKTRACE__
      catch
        kind, reason ->
          Backend.ingest_abort(writer)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end

    case finish_writer(result, writer, mode) do
      {:finished, outcome} ->
        outcome

      {:abort, outcome} ->
        Backend.ingest_abort(writer)
        outcome
    end
  end

  defp reduce_batches(batches, initial, reducer) do
    case Source.reduce_while(batches, initial, reducer) do
      {result, nil} -> result
      {result, cleanup_error} -> attach_cleanup_error(result, cleanup_error)
    end
  end

  defp attach_cleanup_error({:error, %{reason: reason} = progress}, cleanup_error),
    do: {:error, %{progress | reason: with_cleanup_error(reason, cleanup_error)}}

  defp attach_cleanup_error({:error, reason}, cleanup_error),
    do: {:error, with_cleanup_error(reason, cleanup_error)}

  defp with_cleanup_error(reason, cleanup_error) do
    error = Error.normalize(reason, nil)
    %{error | details: Map.put(error.details, :cleanup_error, cleanup_error)}
  end

  defp push_batch(_writer, {:error, reason}, _count),
    do: {:halt, {:error, %{inserted: 0, commits: 0, version: nil, reason: reason}}}

  defp push_batch(writer, {:ok, %Batch{} = batch}, {:ok, count}) do
    case Backend.ingest_push_batch(writer, batch) do
      {:ok, :ok} -> {:cont, {:ok, count + Batch.size(batch)}}
      {:error, reason} -> {:halt, {:error, %{inserted: 0, reason: reason}}}
    end
  end

  defp push_batch(writer, {:ok, batch}, {:ok, count}) do
    case Backend.ingest_push(writer, batch) do
      {:ok, :ok} -> {:cont, {:ok, count + length(batch)}}
      {:error, reason} -> {:halt, {:error, %{inserted: 0, reason: reason}}}
    end
  end

  defp finish_writer({:ok, _count}, writer, :operation),
    do: {:finished, Backend.ingest_finish(writer)}

  defp finish_writer(error, _writer, :operation), do: {:abort, error}

  defp finish_writer({:ok, 0}, _writer, :append),
    do: {:abort, {:ok, %WriteResult{inserted: 0, commits: 0}}}

  defp finish_writer(result, writer, mode) when mode in [:append, :overwrite],
    do: finish_writer(result, writer)

  defp finish_writer({:ok, _}, writer) do
    case Backend.ingest_finish(writer) do
      {:error, reason} -> {:finished, {:error, %{inserted: 0, reason: reason}}}
      {:ok, result} -> {:finished, {:ok, %{WriteResult.counts(result, :add) | commits: 1}}}
    end
  end

  defp finish_writer(error, _writer), do: {:abort, error}
end
