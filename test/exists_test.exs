# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSql.ExistsTest do
  use ExUnit.Case, async: true

  require Ash.Query

  defmodule SqlImplementation do
    use AshSql.Implementation
    def table(_), do: "records"
    def schema(_), do: nil
    def repo(_, _), do: AshSql.ExistsTest.SqlRepo
    def parameterized_type(_, _), do: nil
    def determine_types(_, values), do: {Enum.map(values, fn _ -> nil end), nil}
    def manual_relationship_function, do: :ash_sql_test_join
    def manual_relationship_subquery_function, do: :ash_sql_test_subquery
  end

  defmodule SqlRepo do
    def config, do: []
  end

  # Builds real SQL queries without requiring a database or a downstream data layer.
  defmodule SqlDataLayer do
    require Ecto.Query

    def can?(_, {:filter_relationship, _}), do: true
    def can?(_, {:filter_expr, _}), do: true
    def can?(_, feature), do: feature in [:read, :filter, :boolean_filter, :nested_expressions]

    def resource_to_query(_, _), do: Ecto.Query.from(row in "records")

    def set_context(resource, query, context) do
      root = context[:data_layer][:start_bindings_at] || 0
      query = Ecto.Query.from(row in query, as: ^root)
      {:ok, AshSql.Bindings.default_bindings(query, resource, SqlImplementation, context)}
    end

    def filter(query, filter, resource), do: AshSql.Filter.filter(query, filter, resource)
  end

  defmodule Node do
    use Ash.Resource, domain: AshSql.ExistsTest.Domain, data_layer: SqlDataLayer

    attributes do
      integer_primary_key(:id)
      attribute(:parent_id, :integer)
    end

    relationships do
      has_many(:children, __MODULE__, destination_attribute: :parent_id)
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Domain do
    use Ash.Domain, validate_config_inclusion?: false

    resources do
      resource(Node)
    end
  end

  # Ecto resolves `parent_as/1` to the closest enclosing query with that binding, so a nested
  # `exists` that reuses a name hides the binding of the query around it.
  test "nested exists subqueries don't reuse the bindings of the queries around them" do
    # Without a predicate next to it, Ash folds a nested `exists` into the path of the outer one
    {:ok, query} =
      Node
      |> Ash.Query.filter(
        exists(children, id > 1 and exists(children, id > 2 and exists(children, id > 3)))
      )
      |> Ash.Query.data_layer_query()

    bindings = nested_bindings(query)

    assert length(bindings) == 4
    assert bindings == Enum.uniq(bindings)
  end

  defp nested_bindings(query) do
    nested =
      for where <- query.wheres,
          %Ecto.SubQuery{query: subquery} <- where.subqueries,
          binding <- nested_bindings(subquery),
          do: binding

    Map.keys(query.aliases) ++ nested
  end
end
