defmodule LanceDB.ColumnarAndPackedVectorsTest do
  use LanceDB.DataCase, async: true
  alias LanceDB.{Batch, Connection, Error, Index, Query, Schema, Source, Table}

  setup %{path: path} do
    {:ok, conn} = Connection.connect(path)
    %{conn: conn}
  end

  defp pack_f32(values), do: for(v <- values, into: <<>>, do: <<v::float-32-native>>)
  defp pack_f64(values), do: for(v <- values, into: <<>>, do: <<v::float-64-native>>)
  defp pack_f16(values), do: for(v <- values, into: <<>>, do: <<v::float-16-native>>)

  test "Batch.to_columns/2 returns columnar maps and optional packed native-endian vectors" do
    schema =
      Schema.new(
        id: :int64,
        label: :string,
        f32: {:vector, 2, :float32},
        f64: {:vector, 2, :float64},
        f16: {:vector, 2, :float16},
        u8: {:vector, 2, :uint8}
      )

    rows = [
      %{
        id: 1,
        label: "a",
        f32: {:binary, pack_f32([1.0, 2.5])},
        f64: {:binary, pack_f64([0.125, -3.5])},
        f16: {:binary, pack_f16([1.5, -2.0])},
        u8: {:binary, <<10, 200>>}
      },
      %{
        id: 2,
        label: nil,
        f32: nil,
        f64: [4.0, 5.0],
        f16: [0.5, 0.25],
        u8: [1, 2]
      }
    ]

    assert {:ok, batch} = Batch.from_rows(rows, schema)

    assert {:ok, cols} = Batch.to_columns(batch)
    assert cols["id"] == [1, 2]
    assert cols["label"] == ["a", nil]
    assert cols["f32"] == [[1.0, 2.5], nil]
    assert cols["f64"] == [[0.125, -3.5], [4.0, 5.0]]
    assert cols["f16"] == [[1.5, -2.0], [0.5, 0.25]]
    assert cols["u8"] == [[10, 200], [1, 2]]

    assert {:ok, packed} = Batch.to_columns(batch, packed_vectors: true)
    assert packed["id"] == [1, 2]
    assert packed["f32"] == [pack_f32([1.0, 2.5]), nil]
    assert packed["f64"] == [pack_f64([0.125, -3.5]), pack_f64([4.0, 5.0])]
    assert packed["f16"] == [pack_f16([1.5, -2.0]), pack_f16([0.5, 0.25])]
    assert packed["u8"] == [<<10, 200>>, <<1, 2>>]

    assert_raise ArgumentError, fn -> Batch.to_columns(batch, packed_vectors: :yes) end
    assert_raise ArgumentError, fn -> Batch.to_columns(batch, unknown: true) end
  end

  test "packed binary vectors work across writes and single, batch, hybrid, and hamming searches",
       %{conn: conn} do
    schema =
      Schema.new(
        id: :int64,
        text: :string,
        f32: {:vector, 2, :float32},
        f64: {:vector, 2, :float64},
        u8: {:vector, 2, :uint8}
      )

    rows = [
      %{
        id: 1,
        text: "rust arrow vector",
        f32: {:binary, pack_f32([1.0, 0.0])},
        f64: {:binary, pack_f64([1.0, 0.0])},
        u8: {:binary, <<0b11110000, 0b00000000>>}
      },
      %{
        id: 2,
        text: "elixir beam concurrency",
        f32: {:binary, pack_f32([0.0, 1.0])},
        f64: {:binary, pack_f64([0.0, 1.0])},
        u8: {:binary, <<0b00001111, 0b11111111>>}
      }
    ]

    assert {:ok, batch} = Batch.from_rows(rows, schema)
    assert {:ok, table} = Connection.create_empty_table(conn, "packed", schema)
    # Exercises single-shot ingest_add_batch fast path.
    assert {:ok, %{inserted: 2, commits: 1, version: 2}} =
             Table.add(table, Source.batches([batch]))

    assert {:ok, [%{"id" => 1} | _]} =
             Query.search(table, {:binary, pack_f32([1.0, 0.0])}, vector_column: :f32, limit: 1)

    assert {:ok, [%{"id" => 2} | _]} =
             Query.search(table, {:binary, pack_f64([0.0, 1.0])}, vector_column: :f64, limit: 1)

    assert {:ok, [%{"id" => 1} | _]} =
             Query.search(table, {:binary, <<0b11110000, 0b00000000>>},
               vector_column: :u8,
               distance: :hamming,
               limit: 1
             )

    assert {:ok, batch_results} =
             Query.batch_search(
               table,
               [{:binary, pack_f32([1.0, 0.0])}, {:binary, pack_f32([0.0, 1.0])}],
               vector_column: :f32,
               limit: 1
             )

    assert Map.new(batch_results, &{&1["query_index"], &1["id"]}) == %{0 => 1, 1 => 2}

    assert {:ok, :created} = Index.create(table, :text, type: :fts)

    assert {:ok, [%{"id" => 2} | _]} =
             Query.hybrid_search(table, {:binary, pack_f32([0.0, 1.0])}, "elixir",
               vector_column: :f32,
               limit: 1
             )
  end

  test "packed binary vectors reject bad lengths, raw strings, and non-finite IEEE-754 bits", %{
    conn: conn
  } do
    schema = Schema.new(id: :int64, vec: {:vector, 2, :float32})
    {:ok, table} = Connection.create_empty_table(conn, "packed_invalid", schema)

    # Raw strings must never be mistaken for packed vectors.
    assert {:error, %Error{kind: :invalid_data}} =
             Batch.from_rows([%{id: 1, vec: "12345678"}], schema)

    assert_raise ArgumentError, fn -> Query.search(table, "12345678") end

    # Wrong byte length (4 bytes instead of 8 for 2x f32)
    assert {:error, %Error{kind: :invalid_data}} =
             Batch.from_rows([%{id: 1, vec: {:binary, pack_f32([1.0])}}], schema)

    # NaN and +Inf in native-endian IEEE-754 float32
    nan_f32 = <<0x7FC00000::unsigned-32-native>>
    inf_f32 = <<0x7F800000::unsigned-32-native>>

    for bad <- [{:binary, nan_f32 <> pack_f32([1.0])}, {:binary, inf_f32 <> pack_f32([1.0])}] do
      assert {:error, %Error{kind: :invalid_data}} = Batch.from_rows([%{id: 1, vec: bad}], schema)
      assert {:error, %Error{kind: :invalid_data}} = Query.search(table, bad)
    end

    assert {:error, %Error{kind: :invalid_data}} =
             Query.search(table, {:binary, pack_f32([1.0])})

    assert_raise ArgumentError, fn -> Query.search(table, {:binary, <<>>}) end

    assert_raise ArgumentError, fn ->
      Query.batch_search(table, [{:binary, pack_f32([1.0, 2.0])}, {:binary, pack_f32([1.0])}])
    end
  end

  test "single-batch Table.add fast path handles overwrite, batch commits, and schema validation",
       %{conn: conn} do
    schema = Schema.new(id: :int64, name: :string)
    {:ok, table} = Connection.create_empty_table(conn, "fast_batch", schema)
    {:ok, b1} = Batch.from_rows([%{id: 1, name: "a"}], schema)
    {:ok, b2} = Batch.from_rows([%{id: 2, name: "b"}], schema)
    {:ok, empty} = Batch.from_rows([], schema)
    {:ok, wrong} = Batch.from_rows([%{other: 1}], Schema.new(other: :int64))

    assert {:ok, %{inserted: 0, commits: 0, version: nil}} =
             Table.add(table, Source.batches([empty]))

    assert {:ok, %{inserted: 1, commits: 1, version: 2}} =
             Table.add(table, Source.batches([b1]))

    assert {:ok, %{inserted: 2, commits: 2, version: 4}} =
             Table.add(table, Source.batches([b1, b2]), commit: :batch)

    assert {:ok, %{inserted: 1, commits: 1, version: 5}} =
             Table.add(table, Source.batches([b2]), mode: :overwrite)

    assert {:ok, [%{"id" => 2, "name" => "b"}]} = Query.query(table)

    assert {:error,
            %Error{
              kind: :invalid_data,
              details: %{phase: :validation, commit_outcome: :not_started}
            }} =
             Table.add(table, Source.batches([wrong]))
  end

  test "term_codec rejects improper lists and preserves non-UTF-8 binary map keys" do
    list_schema = Schema.new(id: :int64, tags: {:list, :int64})

    assert {:error, %Error{kind: :invalid_data}} =
             Batch.from_rows([%{id: 1, tags: [1 | 2]}], list_schema)

    assert {:error, %Error{kind: :invalid_data}} =
             Batch.from_rows([%{id: 1, tags: []} | :bad], list_schema)

    map_schema = Schema.new(id: :int64, kv: {:map, :binary, :int64})
    key = <<255, 0, 128>>
    assert {:ok, batch} = Batch.from_rows([%{id: 1, kv: %{key => 42}}], map_schema)
    assert {:ok, [%{"id" => 1, "kv" => [{^key, 42}]}]} = Batch.to_rows(batch)
  end
end
