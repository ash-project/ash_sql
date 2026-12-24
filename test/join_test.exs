# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSql.JoinTest do
  use ExUnit.Case, async: true

  require Ash.Query

  alias AshSql.Join

  defmodule SqlImplementation do
    use AshSql.Implementation
    def table(_), do: "records"
    def schema(_), do: "public"
    def repo(_, _), do: nil
    def parameterized_type(_, _), do: nil
    def determine_types(_, values), do: {Enum.map(values, fn _ -> nil end), nil}
    def manual_relationship_function, do: :ash_sql_test_join
    def manual_relationship_subquery_function, do: :ash_sql_test_subquery
  end

  # Builds real SQL queries without requiring a database or a downstream data layer.
  defmodule SqlDataLayer do
    def can?(_, {:join, _}), do: true
    def can?(_, {:filter_relationship, _}), do: true
    def can?(_, {:filter_expr, _}), do: true
    def can?(_, feature), do: feature in [:filter, :boolean_filter, :nested_expressions]

    def resource_to_query(resource, domain),
      do: AshSql.Query.resource_to_query(resource, SqlImplementation, domain)

    def set_context(resource, query, context),
      do: AshSql.Query.set_context(resource, query, SqlImplementation, context)

    def filter(query, filter, resource), do: AshSql.Filter.filter(query, filter, resource)
  end

  defmodule Node do
    use Ash.Resource, domain: AshSql.JoinTest.Domain, data_layer: SqlDataLayer

    attributes do
      integer_primary_key(:id)
      attribute(:parent_id, :integer)
    end

    relationships do
      belongs_to(:parent, __MODULE__, define_attribute?: false)
      has_many(:children, __MODULE__, destination_attribute: :parent_id)

      many_to_many :other_family_children, __MODULE__ do
        through(__MODULE__)
        join_relationship(:children)
        source_attribute_on_join_resource(:parent_id)
        destination_attribute_on_join_resource(:id)
        filter(expr(parent(id) != parent.id))
      end
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Tenanted do
    use Ash.Resource, domain: AshSql.JoinTest.Domain, data_layer: Ash.DataLayer.Ets

    attributes do
      uuid_primary_key(:id)
      attribute(:tenant_id, :string)
    end

    multitenancy do
      strategy(:attribute)
      attribute(:tenant_id)
    end

    actions do
      defaults([:read])

      read :bypass do
        multitenancy(:bypass)
      end
    end
  end

  defmodule Domain do
    use Ash.Domain, validate_config_inclusion?: false

    resources do
      resource(Tenanted)
      resource(Node)
    end
  end

  describe "related_subquery/3" do
    test "nested exists don't reuse the bindings of the queries around them" do
      # Without a predicate next to it, Ash folds a nested `exists` into the path of the outer one
      {:ok, query} =
        Node
        |> Ash.Query.filter(exists(children, id > 1 and exists(children, id > 2)))
        |> Ash.Query.data_layer_query()

      bindings = nested_bindings(query)

      assert length(bindings) == 3
      assert bindings == Enum.uniq(bindings)
    end

    test "a many_to_many's join row doesn't reuse a binding of its destination's own joins" do
      assert {:ok, _query} =
               Node
               |> Ash.Query.filter(other_family_children.id > 1)
               |> Ash.Query.data_layer_query()
    end
  end

  defp nested_bindings(query) do
    nested =
      for where <- query.wheres,
          %Ecto.SubQuery{query: subquery} <- where.subqueries,
          binding <- nested_bindings(subquery),
          do: binding

    Map.keys(query.aliases) ++ nested
  end

  describe "handle_attribute_multitenancy/3" do
    # Ash resolves read multitenancy context-first, falling back to the action.
    for {context, action, filtered?} <- [
          {nil, :read, true},
          {nil, :bypass, false},
          {:allow_global, :bypass, true},
          {:enforce, :bypass, true},
          {:bypass_all, :read, false}
        ] do
      test "#{inspect(context)} context with the #{action} action matches Ash" do
        query = tenanted_query(unquote(context), unquote(action))

        {:ok, ash_query} = Ash.Actions.Read.handle_multitenancy(query)
        sql_query = Join.handle_attribute_multitenancy(query, "acme", query.action)

        assert filtered?(sql_query) == unquote(filtered?)
        assert filtered?(sql_query) == filtered?(ash_query)
      end
    end

    test "a bypass_all context applies without a read action" do
      query = tenanted_query(:bypass_all, :read)

      refute filtered?(Join.handle_attribute_multitenancy(query, "acme"))
    end

    test "the tenant filter applies without a read action or context" do
      query = tenanted_query(nil, :read)

      assert filtered?(Join.handle_attribute_multitenancy(query, "acme"))
    end

    test "the tenant filter uses the given tenant when the query has none" do
      query = Ash.Query.for_read(Tenanted, :read)

      assert inspect(Join.handle_attribute_multitenancy(query, "acme").filter) =~
               ~s(tenant_id == "acme")
    end
  end

  defp tenanted_query(context, action) do
    Tenanted
    |> then(fn query ->
      if context do
        Ash.Query.set_context(query, %{private: %{multitenancy: context}})
      else
        Ash.Query.new(query)
      end
    end)
    |> Ash.Query.for_read(action, %{}, tenant: "acme")
  end

  defp filtered?(query), do: not is_nil(query.filter)

  defp query(data_layer_context \\ %{}) do
    %{__ash_bindings__: %{context: %{data_layer: data_layer_context}}}
  end

  describe "left_join_only?/3" do
    test "a select-context join is never inner joined" do
      assert Join.left_join_only?(query(), [left_only?: true], false)
    end

    test "a filter-context join may still be inner joined" do
      refute Join.left_join_only?(query(), [], false)
    end

    test "the data layer context can force left joins" do
      assert Join.left_join_only?(query(%{no_inner_join?: true}), [], false)
    end

    test "an explicit no_inner_join? forces left joins" do
      assert Join.left_join_only?(query(), [], true)
    end

    test "returns a boolean rather than nil" do
      assert Join.left_join_only?(query(), [], false) == false
    end
  end
end
