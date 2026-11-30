defmodule LanceDB.ColumnarAndPackedVectorsTest do
  use LanceDB.DataCase, async: true
  use ExUnitProperties
  alias LanceDB.{Batch, Connection, Error, History, Index, Query, Schema, Source, Table}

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

  test "Batch.from_columns/2 supports columnar maps, flat packed vector columns, and validation" do
    schema =
      Schema.new(
        id: :int64,
        label: :string,
        f32: {:vector, 2, :float32},
        f64: {:vector, 2, :float64},
        f16: {:vector, 2, :float16},
        u8: {:vector, 2, :uint8}
      )

    flat_f32 = pack_f32([1.0, 2.5, -0.5, 4.0])
    flat_f64 = pack_f64([0.125, -3.5, 4.0, 5.0])
    flat_f16 = pack_f16([1.5, -2.0, 0.5, 0.25])
    flat_u8 = <<10, 200, 1, 2>>

    {:ok, batch} =
      Batch.from_columns(
        %{
          id: [1, 2],
          label: ["a", nil],
          f32: {:binary, flat_f32},
          f64: {:binary, flat_f64},
          f16: {:binary, flat_f16},
          u8: {:binary, flat_u8}
        },
        schema
      )

    assert 2 == Batch.size(batch)

    assert {:ok, cols} = Batch.to_columns(batch)
    assert cols["id"] == [1, 2]
    assert cols["label"] == ["a", nil]
    assert cols["f32"] == [[1.0, 2.5], [-0.5, 4.0]]
    assert cols["f64"] == [[0.125, -3.5], [4.0, 5.0]]
    assert cols["f16"] == [[1.5, -2.0], [0.5, 0.25]]
    assert cols["u8"] == [[10, 200], [1, 2]]

    # Round-trip Batch.to_columns/1 output back through Batch.from_columns/2.
    assert {:ok, roundtripped} = Batch.from_columns(cols, schema)
    assert Batch.to_rows(roundtripped) == Batch.to_rows(batch)

    # Empty columns (both empty lists and empty flat vector binaries).
    assert {:ok, empty} =
             Batch.from_columns(
               %{
                 id: [],
                 label: [],
                 f32: {:binary, <<>>},
                 f64: [],
                 f16: [],
                 u8: {:binary, <<>>}
               },
               schema
             )

    assert 0 == Batch.size(empty)

    # Validation errors.
    simple = Schema.new(id: :int64, vec: {:vector, 2, :float32})
    nan_f32 = <<0x7FC00000::unsigned-32-native>>

    for invalid <- [
          :not_a_map,
          %URI{},
          %{id: [1]},
          %{id: [1], vec: [[1.0, 2.0]], extra: [1]},
          %{:id => [1], "id" => [1], :vec => [[1.0, 2.0]]},
          %{id: [1, 2], vec: [[1.0, 2.0]]},
          %{id: [1, 2], vec: {:binary, pack_f32([1.0, 2.0])}},
          %{id: [1], vec: {:binary, pack_f32([1.0])}},
          %{id: [1], vec: {:binary, nan_f32 <> pack_f32([1.0])}},
          %{id: {:binary, <<1, 2, 3, 4, 5, 6, 7, 8>>}, vec: [[1.0, 2.0]]},
          %{id: [1 | 2], vec: [[1.0, 2.0]]}
        ] do
      assert {:error, %Error{kind: :invalid_data}} = Batch.from_columns(invalid, simple)
    end
  end

  test "single-batch Table.add rejects snapshots and delivers progress notifications", %{
    conn: conn
  } do
    schema = Schema.new(id: :int64, vec: {:vector, 2, :float32})
    {:ok, table} = Connection.create_empty_table(conn, "batch_contracts", schema)

    {:ok, batch} =
      Batch.from_columns(%{id: [1, 2], vec: {:binary, pack_f32([1.0, 0.0, 0.0, 1.0])}}, schema)

    {:ok, snapshot} = History.snapshot(table, 1)

    assert {:error,
            %Error{
              kind: :invalid_data,
              operation: :add,
              details: %{phase: :validation, commit_outcome: :not_started}
            }} = Table.add(snapshot, Source.batches([batch]))

    tag = make_ref()

    assert {:ok, %{inserted: 2, commits: 1}} =
             Table.add(table, Source.batches([batch]), progress: {self(), tag})

    assert_receive {:lancedb_write_progress, ^tag, %{done: true, output_rows: rows}}
                   when is_integer(rows) and rows >= 0
  end

  property "Batch.from_columns/2 and Batch.to_columns/2 agree with row codecs across vector dtypes" do
    dtype_gen = member_of([:float16, :float32, :float64, :uint8])

    check all(
            dtype <- dtype_gen,
            dim <- integer(1..6),
            n <- integer(0..8),
            ids <- list_of(integer(-10_000..10_000), length: n),
            labels <- list_of(one_of([constant(nil), string(:utf8, max_length: 12)]), length: n),
            vec_present <- list_of(boolean(), length: n),
            raw_vecs <- list_of(vector_gen(dtype, dim), length: n),
            max_runs: 25
          ) do
      schema = Schema.new(id: :int64, label: :string, vec: {:vector, dim, dtype})

      vecs_list =
        Enum.zip_with(vec_present, raw_vecs, fn
          true, v -> v
          false, _ -> nil
        end)

      vecs_packed =
        Enum.map(vecs_list, fn
          nil -> nil
          v -> {:binary, pack_vector(dtype, v)}
        end)

      rows =
        Enum.zip_with([ids, labels, vecs_list], fn [id, label, vec] ->
          %{id: id, label: label, vec: vec}
        end)

      assert {:ok, from_rows} = Batch.from_rows(rows, schema)

      assert {:ok, from_cols} =
               Batch.from_columns(%{id: ids, label: labels, vec: vecs_packed}, schema)

      assert Batch.to_rows(from_cols) == Batch.to_rows(from_rows)
      assert {:ok, cols} = Batch.to_columns(from_cols)
      assert {:ok, cols_packed} = Batch.to_columns(from_cols, packed_vectors: true)
      assert cols["id"] == ids
      assert cols["label"] == labels

      expected_packed =
        Enum.map(vecs_list, fn
          nil -> nil
          v -> pack_vector(dtype, v)
        end)

      assert cols_packed["vec"] == expected_packed

      # When all vectors are non-null, flat contiguous binary column matches too.
      if Enum.all?(vec_present) do
        flat = IO.iodata_to_binary(expected_packed)

        assert {:ok, from_flat} =
                 Batch.from_columns(%{id: ids, label: labels, vec: {:binary, flat}}, schema)

        assert Batch.to_rows(from_flat) == Batch.to_rows(from_rows)
      end
    end
  end

  test "non-Latin-1 Unicode atom keys decode across rows, columns, structs, and JSON objects", %{
    conn: conn
  } do
    schema =
      Schema.new([
        {"雪", :int64},
        {"meta", {:struct, [{"日本語", :string}]}},
        {"payload", :json}
      ])

    # Both atom and string spellings work in Batch.from_rows, Batch.from_columns, and JSON objects.
    atom_row = %{
      :雪 => 1,
      meta: %{:日本語 => "東京"},
      payload: %{:雪 => "snow", :日本語 => 2}
    }

    string_row = %{
      "雪" => 2,
      "meta" => %{"日本語" => "大阪"},
      "payload" => %{"雪" => "ice", "日本語" => 3}
    }

    assert {:ok, row_batch} = Batch.from_rows([atom_row, string_row], schema)

    assert {:ok, col_batch} =
             Batch.from_columns(
               %{
                 :雪 => [1, 2],
                 meta: [%{:日本語 => "東京"}, %{"日本語" => "大阪"}],
                 payload: [%{:雪 => "snow", :日本語 => 2}, %{"雪" => "ice", "日本語" => 3}]
               },
               schema
             )

    assert Batch.to_rows(col_batch) == Batch.to_rows(row_batch)

    assert {:ok, table} =
             Connection.create_table(conn, "unicode_atoms", [atom_row], schema: schema)

    assert {:ok, _} = Table.add(table, [string_row])

    assert {:ok,
            [
              %{
                "雪" => 1,
                "meta" => %{"日本語" => "東京"},
                "payload" => %{"雪" => "snow", "日本語" => 2}
              },
              %{
                "雪" => 2,
                "meta" => %{"日本語" => "大阪"},
                "payload" => %{"雪" => "ice", "日本語" => 3}
              }
            ]} = Query.query(table, order_by: [asc: "雪"])

    # Duplicate-key detection catches atom + string collisions for non-Latin-1 keys.
    dup_row = %{:雪 => 1, "雪" => 2, meta: %{"日本語" => "a"}, payload: %{}}
    assert {:error, %LanceDB.Error{kind: :invalid_data}} = Batch.from_rows([dup_row], schema)

    dup_cols = %{:雪 => [1], "雪" => [2], meta: [%{"日本語" => "a"}], payload: [%{}]}
    assert {:error, %LanceDB.Error{kind: :invalid_data}} = Batch.from_columns(dup_cols, schema)

    dup_json = %{:雪 => 1, meta: %{"日本語" => "a"}, payload: %{:雪 => 1, "雪" => 2}}
    assert {:error, %LanceDB.Error{kind: :invalid_data}} = Batch.from_rows([dup_json], schema)
  end

  test "Batch.to_columns with packed_vectors: true packs vectors inside nested lists and structs" do
    schema =
      Schema.new(
        id: :int64,
        multivec: {:list, {:vector, 2, :float32}},
        meta: {:struct, [vec: {:vector, 2, :float32}]}
      )

    v1 = pack_f32([1.0, 2.0])
    v2 = pack_f32([3.0, 4.0])

    {:ok, batch} =
      Batch.from_rows(
        [
          %{id: 1, multivec: [[1.0, 2.0], [3.0, 4.0]], meta: %{vec: [1.0, 2.0]}},
          %{id: 2, multivec: nil, meta: nil},
          %{id: 3, multivec: [nil, [3.0, 4.0]], meta: %{vec: nil}}
        ],
        schema
      )

    assert {:ok,
            %{
              "id" => [1, 2, 3],
              "multivec" => [[^v1, ^v2], nil, [nil, ^v2]],
              "meta" => [%{"vec" => ^v1}, nil, %{"vec" => nil}]
            }} = Batch.to_columns(batch, packed_vectors: true)

    assert {:ok,
            %{
              "id" => [1, 2, 3],
              "multivec" => [[[1.0, 2.0], [3.0, 4.0]], nil, [nil, [3.0, 4.0]]],
              "meta" => [%{"vec" => [1.0, 2.0]}, nil, %{"vec" => nil}]
            }} = Batch.to_columns(batch, packed_vectors: false)
  end

  test "single-batch overwrite preserves destination table schema metadata", %{conn: conn} do
    dest_schema = Schema.new([id: :int64, label: :string], %{"origin" => "destination"})
    source_schema = Schema.new([id: :int64, label: :string], %{"origin" => "source"})

    {:ok, table} =
      Connection.create_table(conn, "overwrite_meta", [%{id: 1, label: "old"}],
        schema: dest_schema
      )

    {:ok, batch} = Batch.from_rows([%{id: 2, label: "new"}], source_schema)

    assert {:ok, %LanceDB.WriteResult{inserted: 1}} =
             Table.add(table, Source.batches([batch]), mode: :overwrite)

    assert {:ok, %Schema{metadata: %{"origin" => "destination"}}} = Table.schema(table)
    assert {:ok, [%{"id" => 2, "label" => "new"}]} = Query.query(table)
  end

  test "Table.update/3 accepts packed {:binary, bytes} vectors directly via term_codec", %{
    conn: conn
  } do
    schema =
      Schema.new(
        id: :int64,
        f32: {:vector, 2, :float32},
        f64: {:vector, 2, :float64},
        f16: {:vector, 2, :float16},
        u8: {:vector, 2, :uint8}
      )

    {:ok, table} =
      Connection.create_table(
        conn,
        "packed_update",
        [%{id: 1, f32: [0.0, 0.0], f64: [0.0, 0.0], f16: [0.0, 0.0], u8: [0, 0]}],
        schema: schema
      )

    assert {:ok, %{updated: 1}} =
             Table.update(
               table,
               %{
                 f32: {:binary, pack_f32([1.5, -2.25])},
                 f64: {:binary, pack_f64([0.125, -3.5])},
                 f16: {:binary, pack_f16([0.5, 2.0])},
                 u8: {:binary, <<7, 250>>}
               },
               filter: "id = 1"
             )

    assert {:ok,
            [
              %{
                "id" => 1,
                "f32" => [1.5, -2.25],
                "f64" => [0.125, -3.5],
                "f16" => [0.5, 2.0],
                "u8" => [7, 250]
              }
            ]} = Query.query(table)

    assert {:error, %Error{kind: :invalid_data}} =
             Table.update(table, %{f32: {:binary, <<1, 2, 3>>}}, filter: "id = 1")
  end

  defp vector_gen(:uint8, dim), do: list_of(integer(0..255), length: dim)
  defp vector_gen(:float16, dim), do: list_of(map(integer(-100..100), &(&1 / 4.0)), length: dim)
  defp vector_gen(:float32, dim), do: list_of(map(integer(-1000..1000), &(&1 / 8.0)), length: dim)
  defp vector_gen(:float64, dim), do: list_of(float(min: -1.0e6, max: 1.0e6), length: dim)

  defp pack_vector(:float16, v), do: pack_f16(v)
  defp pack_vector(:float32, v), do: pack_f32(v)
  defp pack_vector(:float64, v), do: pack_f64(v)
  defp pack_vector(:uint8, v), do: :erlang.list_to_binary(v)
end
