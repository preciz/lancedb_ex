defmodule LanceDB.Query.Plan do
  @moduledoc false
  @enforce_keys [:request]
  defstruct [:request]

  @type t :: %__MODULE__{request: map()}

  @spec new(map()) :: t()
  def new(request), do: %__MODULE__{request: request}
end
