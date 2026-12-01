# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSql do
  @moduledoc false
  def dynamic_repo(
        resource,
        sql_behaviour,
        %{
          __ash_bindings__: %{context: %{data_layer: %{repo: repo}}}
        } = query
      ) do
    repo || sql_behaviour.repo(resource, repo_type(query))
  end

  def dynamic_repo(
        resource,
        sql_behaviour,
        %_{context: %{data_layer: %{repo: repo}}} = query
      ) do
    repo || sql_behaviour.repo(resource, repo_type(query))
  end

  def dynamic_repo(resource, sql_behaviour, query) do
    sql_behaviour.repo(resource, repo_type(query))
  end

  defp repo_type(%{lock: lock}) when not is_nil(lock), do: :mutate
  defp repo_type(%struct{}), do: struct_to_repo_type(struct)
  defp repo_type(_), do: :read

  @repo_opts_schema [
    log: [type: {:in, [nil, true, false | Logger.levels()]}],
    telemetry_event: [
      type: {:or, [{:in, [nil, false]}, {:custom, __MODULE__, :telemetry_event, []}]}
    ],
    telemetry_options: [type: :any]
  ]

  @context_schema Spark.Options.new!(repo_opts: [type: {:keyword_list, @repo_opts_schema}])

  def repo_opts(_repo, sql_behaviour, timeout, tenant, resource, context \\ %{}) do
    if Ash.Resource.Info.multitenancy_strategy(resource) == :context do
      [prefix: tenant]
    else
      if schema = sql_behaviour.schema(resource) do
        [prefix: schema]
      else
        []
      end
    end
    |> add_timeout(timeout)
    |> Keyword.merge(context_repo_opts(context))
  end

  defp context_repo_opts(context) do
    case context[:data_layer][:repo_opts] do
      nil ->
        []

      repo_opts ->
        [repo_opts: repo_opts]
        |> Spark.Options.validate!(@context_schema)
        |> Keyword.fetch!(:repo_opts)
    end
  end

  @doc false
  def telemetry_event([_ | _] = event) do
    if Enum.all?(event, &is_atom/1) do
      {:ok, event}
    else
      {:error, "expected a non-empty list of atoms"}
    end
  end

  def telemetry_event(_event), do: {:error, "expected a non-empty list of atoms"}

  defp add_timeout(opts, timeout) when not is_nil(timeout) do
    Keyword.put(opts, :timeout, timeout)
  end

  defp add_timeout(opts, _), do: opts

  defp struct_to_repo_type(struct) do
    case struct do
      Ash.Changeset -> :mutate
      Ash.Query -> :read
      Ecto.Query -> :read
      Ecto.Changeset -> :mutate
    end
  end
end
