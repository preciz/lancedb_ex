defmodule LanceDB.Result do
  @moduledoc false

  @spec decode(LanceDB.Native.result(String.t())) ::
          {:ok, term()} | {:error, LanceDB.Native.error() | JSON.decode_error_reason()}
  def decode({:ok, json}), do: JSON.decode(json)
  def decode({:error, reason}), do: {:error, reason}
end
