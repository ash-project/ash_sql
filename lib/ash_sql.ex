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

  @repo_option_keys [:log, :telemetry_event, :telemetry_options]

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

      opts ->
        with true <- Keyword.keyword?(opts),
             {:ok, opts} <- Keyword.validate(opts, @repo_option_keys),
             true <- Enum.all?(opts, &valid_repo_option?/1) do
          opts
        else
          _ ->
            raise ArgumentError,
                  "context.data_layer.repo_opts must be a keyword list that sets each of " <>
                    "#{inspect(@repo_option_keys)} at most once, to a value Ecto accepts"
        end
    end
  end

  defp valid_repo_option?({:log, level}), do: is_boolean(level) or level in Logger.levels()

  defp valid_repo_option?({:telemetry_event, event}),
    do: is_nil(event) or (is_list(event) and event != [] and Enum.all?(event, &is_atom/1))

  defp valid_repo_option?({:telemetry_options, options}), do: Keyword.keyword?(options)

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
