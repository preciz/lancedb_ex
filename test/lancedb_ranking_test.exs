defmodule LanceDB.RankingTest do
  use LanceDB.DataCase, async: true

  setup %{path: path} do
    {:ok, conn} = LanceDB.connect(path)

    rows = [
      %{id: 1, priority: nil, text: "elixir elixir elixir", vector: [0, 0], bytes: <<255>>},
      %{id: 2, priority: 3, text: "elixir programming", vector: [1, 0], bytes: <<128>>},
      %{
        id: 3,
        priority: 1,
        text: "elixir language programming programming",
        vector: [3, 0],
        bytes: <<0>>
      },
      %{id: 4, priority: 2, text: "unrelated", vector: [9, 0], bytes: <<1>>}
    ]

    {:ok, table} =
      LanceDB.Connection.create_table(conn, "docs", rows,
        schema: [
          id: :int64,
          priority: :int32,
          text: :string,
          vector: {:vector, 2},
          bytes: :binary
        ]
      )

    {:ok, :created} = LanceDB.Index.create(table, :text, type: :fts)
    %{table: table, conn: conn}
  end

  test("null placement and multi-column ordering work across query kinds", %{table: table}) do
    for {direction, expected} <- [
          asc_nulls_first: [1, 3, 4, 2],
          asc_nulls_last: [3, 4, 2, 1],
          desc_nulls_first: [1, 2, 4, 3],
          desc_nulls_last: [2, 4, 3, 1]
        ] do
      opts = [limit: 4, order_by: [{direction, :priority}, asc: :id], columns: [:id]]
      assert {:ok, rows} = LanceDB.Query.query(table, opts)
      assert Enum.map(rows, & &1["id"]) == expected
      assert {:ok, rows} = LanceDB.Query.search(table, [0, 0], opts)
      assert Enum.map(rows, & &1["id"]) == expected
      assert {:ok, rows} = LanceDB.Query.hybrid_search(table, [0, 0], "elixir", opts)
      assert Enum.map(rows, & &1["id"]) == expected
      assert Enum.all?(rows, &(Map.keys(&1) |> Enum.sort() == ["_relevance_score", "id"]))
    end

    assert {:ok, rows} =
             LanceDB.Query.full_text_search(table, "elixir",
               order_by: [asc_nulls_first: :priority],
               columns: [:id]
             )

    assert Enum.map(rows, & &1["id"]) == [1, 3, 2]
    assert Enum.all?(rows, &(Map.keys(&1) |> Enum.sort() == ["_score", "id"]))
  end

  test("ordering survives computed projections and streaming", %{table: table}) do
    opts = [order_by: [desc: :id], select: [id: "-id"], limit: 4]
    assert {:ok, rows} = LanceDB.Query.search(table, [0, 0], opts)
    assert Enum.map(rows, & &1["id"]) == [-4, -3, -2, -1]

    assert rows ==
             LanceDB.TestSupport.rows(table, Keyword.put(opts, :vector, [0, 0])) |> Enum.to_list()

    assert {:ok, rows} = LanceDB.Query.full_text_search(table, "elixir", opts)
    assert Enum.map(rows, & &1["id"]) == [-3, -2, -1]
    assert {:ok, rows} = LanceDB.Query.hybrid_search(table, [0, 0], "elixir", opts)
    assert Enum.map(rows, & &1["id"]) == [-4, -3, -2, -1]
  end

  test("search ordering operates on each query's candidate budget", %{table: table}) do
    assert {:ok, rows} = LanceDB.Query.search(table, [0, 0], limit: 2, order_by: [desc: :id])
    assert Enum.map(rows, & &1["id"]) == [2, 1]

    assert {:ok, rows} =
             LanceDB.Query.batch_search(table, [[0, 0], [9, 0]], limit: 2, order_by: [asc: :id])

    assert rows |> Enum.group_by(& &1["query_index"], & &1["id"]) == %{0 => [1, 2], 1 => [3, 4]}

    assert {:ok, rows} =
             LanceDB.Query.search(table, [0, 0], limit: 1, offset: 1, order_by: [desc: :id])

    assert Enum.map(rows, & &1["id"]) == [1]
  end

  test "validates ranking and ordering options before native calls" do
    for opts <- [
          [order_by: [up: :id]],
          [order_by: [asc_nulls_first: nil]]
        ] do
      assert_raise ArgumentError, fn ->
        LanceDB.Query.hybrid_search(%LanceDB.Table{resource: make_ref()}, [1, 0], "term", opts)
      end
    end
  end

  test("indexed and multivector searches retain candidate ordering", %{table: table, conn: conn}) do
    assert {:ok, :created} =
             LanceDB.Index.create(table, :vector, type: :ivf_flat, num_partitions: 1)

    assert {:ok, rows} =
             LanceDB.Query.search(table, [0, 0],
               limit: 2,
               nprobes: 1,
               order_by: [desc: :id],
               select: [value: "id * 2"]
             )

    assert Enum.map(rows, & &1["value"]) == [4, 2]

    assert {:ok, rows} =
             LanceDB.Query.full_text_search(table, "elixir", limit: 2, order_by: [desc: :id])

    assert Enum.map(rows, & &1["id"]) == [3, 2]

    {:ok, multi} =
      LanceDB.Connection.create_table(
        conn,
        "multi",
        [
          %{id: 1, vectors: [[1, 0]]},
          %{id: 2, vectors: [[0, 1]]},
          %{id: 3, vectors: [[0.8, 0.2]]}
        ],
        schema: [id: :int64, vectors: {:list, {:vector, 2}}]
      )

    assert {:ok, rows} =
             LanceDB.Query.multivector_search(multi, [[1, 0]],
               limit: 2,
               vector_column: :vectors,
               order_by: [desc: :id]
             )

    assert Enum.map(rows, & &1["id"]) == [3, 1]
  end

  test("ordering rejects missing keys", %{table: table}) do
    assert {:error, _} =
             LanceDB.Query.hybrid_search(table, [0, 0], "elixir", order_by: [asc: :missing])

    assert {:error, _} = LanceDB.Query.search(table, [0, 0], order_by: [asc: :missing])

    assert {:error, _} =
             LanceDB.Query.full_text_search(table, "elixir", order_by: [asc: :missing])
  end

  test("hybrid result contracts agree across channels and execution modes", %{table: table}) do
    for channels <- [[], [distance_range: {1000, nil}], [filter: "id < 0"]],
        row_ids <- [false, true] do
      opts =
        channels ++
          [
            vector: [0, 0],
            text: "elixir",
            order_by: [asc_nulls_last: :priority, desc: :id],
            select: [key: "id", payload: "bytes"],
            with_row_id: row_ids,
            limit: 2,
            offset: 1
          ]

      assert {:ok, rows} =
               LanceDB.Query.hybrid_search(
                 table,
                 [0, 0],
                 "elixir",
                 Keyword.drop(opts, [:vector, :text])
               )

      assert rows == LanceDB.TestSupport.rows(table, opts ++ [batch_size: 1]) |> Enum.to_list()
      assert {:ok, schema} = LanceDB.TestSupport.output_schema(table, opts)
      names = Enum.map(schema.fields, & &1.name) |> Enum.sort()

      expected =
        ["key", "payload", "_relevance_score"] ++
          if row_ids do
            ["_rowid"]
          else
            []
          end

      assert names == Enum.sort(expected)
      assert Enum.all?(rows, &(Enum.sort(Map.keys(&1)) == names))
      assert Enum.all?(rows, &is_binary(&1["payload"]))
      assert {:ok, analysis} = LanceDB.TestSupport.analyze_plan(table, opts)
      assert String.ends_with?(analysis, "Output: rows=#{length(rows)}\n")
    end
  end
end
