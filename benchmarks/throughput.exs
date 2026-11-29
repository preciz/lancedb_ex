# Run with:
#   MIX_ENV=test LANCEDB_BUILD=true mix run benchmarks/throughput.exs
# Pass --baseline on older revisions (e.g. v0.5.1) that predate Batch.to_columns/2
# and {:binary, bytes} packed vectors. Results are JSON; times are microseconds.
defmodule ThroughputBenchmark do
  @moduledoc false
  alias LanceDB.{Batch, Connection, Query, Schema, Source, Table}

  @dim 384
  @batch_rows 1_000
  @write_rows 250

  def run do
    iterations = System.get_env("LANCEDB_BENCH_ITERATIONS", "30") |> String.to_integer()
    baseline? = "--baseline" in System.argv()

    dir =
      Path.join(
        System.tmp_dir!(),
        "lancedb_throughput_bench_#{System.unique_integer([:positive])}"
      )

    schema =
      Schema.new(
        id: :int64,
        category: :string,
        payload: :binary,
        vector: {:vector, @dim, :float32}
      )

    vec_list = for i <- 1..@dim, do: :math.sin(i / 10.0)
    vec_bin = for v <- vec_list, into: <<>>, do: <<v::float-32-native>>
    payload = :binary.copy(<<0, 1, 2, 255>>, 32)

    rows_1k_list =
      for id <- 1..@batch_rows do
        %{id: id, category: "cat_#{rem(id, 10)}", payload: payload, vector: vec_list}
      end

    rows_1k_packed =
      for id <- 1..@batch_rows do
        %{id: id, category: "cat_#{rem(id, 10)}", payload: payload, vector: {:binary, vec_bin}}
      end

    rows_write = Enum.take(rows_1k_list, @write_rows)

    try do
      {:ok, batch_1k} = Batch.from_rows(rows_1k_list, schema)
      {:ok, batch_write} = Batch.from_rows(rows_write, schema)

      measure("batch_from_rows_1k_list", iterations, fn ->
        {:ok, _} = Batch.from_rows(rows_1k_list, schema)
      end)

      if not baseline? do
        measure("batch_from_rows_1k_packed", iterations, fn ->
          {:ok, _} = Batch.from_rows(rows_1k_packed, schema)
        end)
      end

      measure("batch_to_rows_1k", iterations, fn ->
        {:ok, _} = Batch.to_rows(batch_1k)
      end)

      if not baseline? do
        measure("batch_to_columns_1k_packed", iterations, fn ->
          {:ok, _} = Batch.to_columns(batch_1k, packed_vectors: true)
        end)
      end

      {:ok, conn} = Connection.connect(dir)

      {:ok, read_table} =
        Connection.create_table(conn, "read_bench", Source.batches([batch_1k], schema: schema))

      q10 = Query.new(read_table, limit: 10)
      q100 = Query.new(read_table, limit: 100)

      measure("query_all_10", iterations, fn ->
        {:ok, _} = Query.all(q10)
      end)

      measure("query_all_100", iterations, fn ->
        {:ok, _} = Query.all(q100)
      end)

      measure("vector_search_10_list", iterations, fn ->
        {:ok, _} = Query.search(read_table, vec_list, limit: 10)
      end)

      if not baseline? do
        measure("vector_search_10_packed", iterations, fn ->
          {:ok, _} = Query.search(read_table, {:binary, vec_bin}, limit: 10)
        end)
      end

      {:ok, write_rows_table} = Connection.create_empty_table(conn, "write_rows", schema)
      {:ok, write_batch_table} = Connection.create_empty_table(conn, "write_batch", schema)

      measure("table_add_250_rows", min(iterations, 15), fn ->
        {:ok, _} = Table.add(write_rows_table, rows_write, mode: :overwrite)
      end)

      measure("table_add_250_single_batch", min(iterations, 15), fn ->
        {:ok, _} =
          Table.add(write_batch_table, Source.batches([batch_write]), mode: :overwrite)
      end)
    after
      File.rm_rf!(dir)
    end
  end

  defp measure(name, iterations, fun) do
    for _ <- 1..3, do: fun.()
    samples = for _ <- 1..iterations, do: elem(:timer.tc(fun), 0)
    sorted = Enum.sort(samples)

    IO.puts(
      JSON.encode!(%{
        benchmark: name,
        iterations: iterations,
        median_us: Enum.at(sorted, div(iterations, 2)),
        p95_us: Enum.at(sorted, ceil(iterations * 0.95) - 1)
      })
    )
  end
end

ThroughputBenchmark.run()
