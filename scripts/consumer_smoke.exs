path =
  Path.join(
    System.tmp_dir!(),
    "lancedb-consumer-#{System.pid()}-#{System.unique_integer([:positive])}"
  )

try do
  {:ok, db} =
    LanceDB.connect(path, %{},
      index_cache_size_bytes: 0,
      metadata_cache_size_bytes: 0,
      read_consistency_interval_ms: 0,
      timeout_ms: 10_000
    )

  {:ok, table} =
    LanceDB.Connection.create_table(db, "items", [
      %{id: 1, name: "Elixir", text: "Elixir and OTP", vector: [1.0, 0.0]},
      %{id: 2, name: "Bread", text: "Sourdough bread", vector: [0.0, 1.0]}
    ])

  {:ok, 2} = LanceDB.Table.count_rows(table)
  {:ok, reopened} = LanceDB.Connection.open_table(db, "items", timeout_ms: 10_000)
  {:ok, 2} = LanceDB.Table.count_rows(reopened)

  {:ok, %{"scope" => "session", "index" => index, "metadata" => metadata}} =
    LanceDB.Table.cache_stats(reopened)

  for cache <- [index, metadata] do
    %{"num_entries" => 0, "size_bytes" => 0, "capacity_bytes" => nil} = cache
  end

  {:ok, [%{"id" => 1}]} = LanceDB.Query.search(table, [1.0, 0.0], limit: 1)
  IO.puts("Consumer NIF loaded; LanceDB write and vector query passed.")
  IO.puts("Connect/open deadlines, initial cache budgets and cache statistics passed.")

  {:ok, :created} = LanceDB.Index.create(table, :name, type: :fts, name: "names_idx")
  {:ok, :created} = LanceDB.Index.create(table, :text, type: :fts, name: "text_idx")

  {:ok, warm_table} =
    LanceDB.Connection.open_table(db, "items",
      index_cache_size_bytes: 16 * 1024 * 1024,
      metadata_cache_size_bytes: 8 * 1024 * 1024,
      timeout_ms: 10_000
    )

  {:ok, :prewarmed} = LanceDB.Index.prewarm(warm_table, "text_idx")

  {:ok, [%{"id" => 1}]} =
    LanceDB.Query.full_text_search(
      warm_table,
      LanceDB.FTS.multi_match("Elixir", [:name, :text]),
      columns: [:id]
    )

  {:ok, %{"index" => %{"num_entries" => entries}}} = LanceDB.Table.cache_stats(warm_table)
  true = entries > 0
  IO.puts("Multi-column FTS query and index prewarming passed.")

  {:ok, %{"compaction" => compaction, "cleanup" => cleanup}} =
    LanceDB.Maintenance.optimize(table)

  true = is_integer(compaction["fragments_removed"])
  0 = cleanup["old_versions"]
  {:ok, 2} = LanceDB.Table.count_rows(table)
  IO.puts("Standard table optimization, statistics and retained rows passed.")
after
  File.rm_rf!(path)
end
