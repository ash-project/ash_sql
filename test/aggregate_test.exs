# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSql.AggregateTest do
  use ExUnit.Case, async: true

  require Ecto.Query
  require Ash.Query

  defmodule SqlImplementation do
    use AshSql.Implementation
    def table(_), do: "records"
    def schema(_), do: nil
    def repo(_, _), do: AshSql.AggregateTest.SqlRepo
    def parameterized_type(_, _), do: nil
    def determine_types(_, values), do: {Enum.map(values, fn _ -> nil end), nil}
    def manual_relationship_function, do: :ash_sql_test_join
    def manual_relationship_subquery_function, do: :ash_sql_test_subquery
    def list_aggregate(_), do: "array_agg"
  end

  defmodule GroupedImplementation do
    use AshSql.Implementation
    def table(_), do: "records"
    def schema(_), do: nil
    def repo(_, _), do: AshSql.AggregateTest.SqlRepo
    def parameterized_type(_, _), do: nil
    def determine_types(_, values), do: {Enum.map(values, fn _ -> nil end), nil}
    def manual_relationship_function, do: :ash_sql_test_join
    def manual_relationship_subquery_function, do: :ash_sql_test_subquery
    def aggregate_strategy(_), do: :grouped
  end

  defmodule SqlRepo do
    def config, do: []

    def one(_query, opts) do
      send(self(), {:repo_opts, opts})
      %{}
    end

    def exists?(_query, opts) do
      send(self(), {:repo_opts, opts})
      true
    end
  end

  # Build real SQL joins without requiring a database or a downstream data layer.
  defmodule SqlDataLayer do
    require Ecto.Query

    def can?(_, {:aggregate, kind})
        when kind in [:count, :exists, :first, :max, :min, :unrelated],
        do: true

    def can?(_, {:join, _}), do: true
    def can?(_, {:filter_relationship, _}), do: true
    def can?(_, {:filter_expr, _}), do: true

    def can?(_, feature),
      do:
        feature in [:read, :filter, :boolean_filter, :expression_calculation, :nested_expressions]

    def resource_to_query(_, _), do: Ecto.Query.from(row in "records")

    def set_context(resource, query, context) do
      root = context[:data_layer][:start_bindings_at] || 0
      query = Ecto.Query.from(row in query, as: ^root)
      {:ok, AshSql.Bindings.default_bindings(query, resource, SqlImplementation, context)}
    end

    def filter(query, filter, resource), do: AshSql.Filter.filter(query, filter, resource)
  end

  defmodule Member do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: SqlDataLayer

    attributes do
      integer_primary_key(:id)
      attribute(:name, :string)
      attribute(:hidden, :boolean)
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Ticket do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: SqlDataLayer

    attributes do
      integer_primary_key(:id)
    end

    relationships do
      belongs_to(:assignee, Member, attribute_type: :integer)
      has_one(:peer, __MODULE__, source_attribute: :id, destination_attribute: :id)
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Seat do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: SqlDataLayer

    multitenancy do
      strategy(:attribute)
      attribute(:org)
      global?(true)
    end

    attributes do
      integer_primary_key(:id)
      attribute(:org, :string)
      attribute(:venue_id, :integer)
    end

    relationships do
      belongs_to(:venue, AshSql.AggregateTest.Venue,
        define_attribute?: false,
        attribute_type: :integer
      )
    end

    calculations do
      calculate(:next_id, :integer, expr(id + 1))
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Venue do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: SqlDataLayer

    attributes do
      integer_primary_key(:id)
    end

    relationships do
      has_many(:seats, Seat, destination_attribute: :venue_id)
      has_many(:first_seats, Seat, destination_attribute: :venue_id, limit: 2)
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Comment do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: Ash.DataLayer.Ets

    attributes do
      uuid_primary_key(:id)
      attribute(:post_id, :uuid)
      attribute(:score, :integer)
    end

    actions do
      read :read_all do
        primary?(true)
      end
    end
  end

  defmodule Post do
    use Ash.Resource, domain: AshSql.AggregateTest.Domain, data_layer: Ash.DataLayer.Ets

    attributes do
      uuid_primary_key(:id)
      attribute(:min_score, :integer)
    end

    relationships do
      has_many(:comments, Comment, destination_attribute: :post_id)
    end

    aggregates do
      max(:highest_score, :comments, :score)
      count(:high_score_comments, :comments, filter: expr(score >= parent(min_score)))
    end

    actions do
      defaults([:read])
    end
  end

  defmodule Domain do
    use Ash.Domain, validate_config_inclusion?: false

    authorization do
      require_actor?(true)
    end

    resources do
      resource(Post)
      resource(Comment)
      resource(Member)
      resource(Ticket)
      resource(Seat)
      resource(Venue)
    end
  end

  defp build(opts) do
    AshSql.Aggregate.resource_aggregate_to_aggregate(
      Post,
      Ash.Resource.Info.aggregate(Post, :highest_score),
      opts
    )
  end

  test "a parent in a nested aggregate filter does not prevent grouping" do
    query = Ash.Query.filter(Post, high_score_comments > 0)
    {:ok, aggregate} = Ash.Query.Aggregate.new(Post, :matching_posts, :count, query: query)

    assert AshSql.Aggregate.can_group?(Post, aggregate, %Ecto.Query{})
  end

  @repo_opts [telemetry_event: [:custom, :query], telemetry_options: [tag: :test], log: false]

  describe "aggregate queries" do
    # Lateral runs groupable aggregates together in one statement and a lone or ungroupable one
    # on its own; grouped runs one statement per aggregate.
    for {strategy, implementation, kinds, calls} <- [
          {:lateral, SqlImplementation, [:count, :count, :exists], 2},
          {:lateral, SqlImplementation, [:count], 1},
          {:grouped, GroupedImplementation, [:count, :exists, :first], 3}
        ] do
      test "#{strategy} #{inspect(kinds)} aggregates pass the query's repo options to the repo" do
        aggregates =
          unquote(kinds)
          |> Enum.with_index()
          |> Enum.map(fn {kind, index} ->
            opts = if kind == :first, do: [field: :name], else: []
            {:ok, aggregate} = Ash.Query.Aggregate.new(Member, :"agg_#{index}", kind, opts)
            aggregate
          end)

        query =
          Ecto.Query.from(row in "records", as: ^0)
          |> AshSql.Bindings.default_bindings(Member, unquote(implementation), %{
            data_layer: %{repo_opts: @repo_opts}
          })

        assert {:ok, _} =
                 AshSql.AggregateQuery.run_aggregate_query(
                   query,
                   aggregates,
                   Member,
                   unquote(implementation)
                 )

        for _ <- 1..unquote(calls) do
          assert_received {:repo_opts, opts}
          assert Keyword.take(opts, Keyword.keys(@repo_opts)) == @repo_opts
        end

        refute_received {:repo_opts, _}
      end
    end

    test "add_single_aggs/5 keeps the repo options when it rebuilds a distinct query" do
      {:ok, aggregate} = Ash.Query.Aggregate.new(Member, :count, :count)

      query =
        Ecto.Query.from(row in {"records", Member}, as: ^0, distinct: true)
        |> AshSql.Bindings.default_bindings(Member, SqlImplementation, %{
          data_layer: %{repo_opts: @repo_opts}
        })

      AshSql.AggregateQuery.add_single_aggs(nil, Member, query, [aggregate], SqlImplementation)

      assert_received {:repo_opts, opts}
      assert Keyword.take(opts, Keyword.keys(@repo_opts)) == @repo_opts
    end

    test "add_single_aggs/5 still accepts a query without bindings" do
      {:ok, aggregate} = Ash.Query.Aggregate.new(Member, :exists, :exists)
      query = Ecto.Query.from(row in "records")

      assert %{exists: true} =
               AshSql.AggregateQuery.add_single_aggs(
                 nil,
                 Member,
                 query,
                 [aggregate],
                 SqlImplementation
               )

      assert_received {:repo_opts, []}
    end
  end

  describe "resource_aggregate_to_aggregate/3" do
    test "passes actor and tenant to the related read which may require an actor" do
      actor = %{id: Ash.UUID.generate()}

      assert {:ok, aggregate} = build(actor: actor, tenant: "acme")

      assert aggregate.query.context.private.actor == actor
      assert aggregate.query.tenant == "acme"
    end

    test "reads the related resource through its primary read action" do
      assert {:ok, aggregate} = build(actor: %{id: Ash.UUID.generate()})

      assert aggregate.query.resource == Comment
      assert aggregate.read_action == :read_all
    end
  end

  describe "shared aggregate normalization" do
    test "reuses a string name after a different definition was requested" do
      {:ok, original} = build(actor: %{id: Ash.UUID.generate()})
      original = %{original | name: "highest_score"}
      filtered = %{original | query: Ash.Query.do_filter(original.query, score: 10)}

      {:ok, query, [first]} = normalize([original])
      {:ok, query, [second]} = normalize([filtered], query)
      {:ok, query, [again]} = normalize([original], query)

      assert is_atom(first.name)
      refute first.name == second.name
      assert again.name == first.name
      assert AshSql.Aggregate.Common.name_for(original, query.__ash_bindings__, []) == first.name
      assert AshSql.Aggregate.Common.name_for(filtered, query.__ash_bindings__, []) == second.name
    end

    test "resolves aliases independently for each attachment path" do
      {:ok, original} = build(actor: %{id: Ash.UUID.generate()})
      original = %{original | name: "highest_score"}
      filtered = %{original | query: Ash.Query.do_filter(original.query, score: 10)}

      {:ok, query, [first]} = normalize([original], nil, {Post, [:first]})
      {:ok, query, [second]} = normalize([filtered], query, {Post, [:second]})

      refute first.name == second.name

      assert AshSql.Aggregate.Common.name_for(original, query.__ash_bindings__, [:first]) ==
               first.name

      assert AshSql.Aggregate.Common.name_for(filtered, query.__ash_bindings__, [:second]) ==
               second.name
    end

    test "resource aggregates retain the actor and tenant during normalization" do
      aggregate = Ash.Resource.Info.aggregate(Post, :highest_score)
      actor = %{id: Ash.UUID.generate()}

      query =
        AshSql.Bindings.default_bindings(%Ecto.Query{}, Post, __MODULE__, %{
          private: %{actor: actor, tenant: "acme"}
        })

      assert {:ok, _, [normalized]} = normalize([aggregate], query)
      assert normalized.load == :highest_score
      assert normalized.query.context.private.actor == actor
      assert normalized.query.tenant == "acme"
    end
  end

  describe "lateral aggregate reselection" do
    setup do
      {:ok, aggregate} = Ash.Query.Aggregate.new(Post, :same_name, :count, path: [:comments])

      # Normalization scopes names by attachment path, so the same name can be
      # bound at the root and at a related path in one query.
      query =
        Ecto.Query.from(row in "posts", as: ^0, select: %{})
        |> AshSql.Bindings.default_bindings(Post, SqlImplementation)
        |> AshSql.Bindings.add_binding(%{type: :aggregate, path: [], aggregates: [aggregate]})
        |> AshSql.Bindings.add_binding(%{
          type: :aggregate,
          path: [:related],
          aggregates: [aggregate]
        })

      %{aggregate: aggregate, query: query}
    end

    test "selects a root aggregate only from the root binding", context do
      {:ok, query} =
        AshSql.Aggregate.Lateral.add_aggregates(context.query, [context.aggregate], Post, true, 0)

      assert selected_bindings(query) == [1]
    end

    test "selects a related aggregate only from its attachment path", context do
      {:ok, query} =
        AshSql.Aggregate.Lateral.add_aggregates(
          context.query,
          [context.aggregate],
          Post,
          true,
          0,
          {Post, [:related]}
        )

      assert selected_bindings(query) == [2]
    end

    test "selects an already joined query aggregate into the aggregates map", context do
      aggregate = %{context.aggregate | load: nil}

      {:ok, query} =
        AshSql.Aggregate.Lateral.add_aggregates(context.query, [aggregate], Post, true, 0)

      assert {:%{}, _, [aggregates: aggregates]} = query.select.expr
      assert selected_keys(aggregates) == [:same_name]
    end

    test "selects an already joined resource aggregate into its load field", context do
      aggregate = %{context.aggregate | load: :count_of_comments}

      {:ok, query} =
        AshSql.Aggregate.Lateral.add_aggregates(context.query, [aggregate], Post, true, 0)

      assert selected_keys(query.select.expr) == [:count_of_comments]
    end
  end

  describe "optimized first aggregate references" do
    setup do
      actor = %{id: 1}

      {:ok, query} =
        Ticket |> Ash.Query.for_read(:read, %{}, actor: actor) |> Ash.Query.data_layer_query()

      filter = Ash.Query.filter(Ticket, assignee.name != "nobody" or id > 0).filter
      {:ok, query} = AshSql.Filter.filter(query, filter, Ticket)

      # Read authorization is supplied as a related query filter by Ash.
      related =
        Member
        |> Ash.Query.for_read(:read, %{}, actor: actor)
        |> Ash.Query.filter(hidden == false)

      {:ok, aggregate} =
        Ash.Query.Aggregate.new(Ticket, :assignee_name, :first,
          path: [:assignee],
          field: :name,
          query: related
        )

      {:ok, query} = AshSql.Aggregate.add_aggregates(query, [aggregate], Ticket, false, 0)
      assert [%{as: 1}, %{as: 2, source: authorized}] = query.joins
      assert filtered_join?(authorized)
      assert is_nil(query.select)

      ref = %Ash.Query.Ref{attribute: aggregate, resource: Ticket}
      %{query: query, ref: ref}
    end

    test "ordinary relationship references do not reuse the aggregate's filtered join",
         context do
      {:ok, query} =
        Ticket
        |> Ash.Query.for_read(:read, %{}, actor: %{id: 1})
        |> Ash.Query.data_layer_query()

      {:ok, query} =
        AshSql.Aggregate.add_aggregates(query, [context.ref.attribute], Ticket, false, 0)

      assert [%{as: 1, source: authorized}] = query.joins
      assert filtered_join?(authorized)

      filter = Ash.Query.filter(Ticket, assignee.name == "Bob").filter
      {:ok, query} = AshSql.Filter.filter(query, filter, Ticket)

      assert [%{as: 1}, %{as: 2, source: ordinary}] = query.joins
      refute filtered_join?(ordinary)
      assert expression_bindings(List.last(query.wheres).expr) == [2]

      {value, _} = AshSql.Expr.dynamic_expr(query, context.ref, query.__ash_bindings__)
      selected = Ecto.Query.select(query, ^value)
      assert expression_bindings(selected.select.expr) == [1]
    end

    test "aggregate predicates read the authorized join without loading the aggregate", context do
      {value, _} =
        AshSql.Expr.dynamic_expr(context.query, context.ref, context.query.__ash_bindings__)

      predicate = Ecto.Query.dynamic(^value == "Bob")
      query = Ecto.Query.where(context.query, ^predicate)
      assert expression_bindings(List.last(query.wheres).expr) == [2]

      ordinary = %Ash.Query.Ref{
        attribute: Ash.Resource.Info.attribute(Member, :name),
        relationship_path: [:assignee],
        resource: Ticket
      }

      assert AshSql.Expr.ref_binding(ordinary, query.__ash_bindings__) == 1
    end

    test "calculation references use the same authorized value as aggregate selection", context do
      {:ok, calculation} =
        Ash.Query.Calculation.new(
          :aggregate_value,
          Ash.Resource.Calculation.Expression,
          [expr: context.ref],
          :string,
          []
        )

      calculation_ref = %Ash.Query.Ref{attribute: calculation, resource: Ticket}

      {value, _} =
        AshSql.Expr.dynamic_expr(context.query, calculation_ref, context.query.__ash_bindings__)

      query = Ecto.Query.select(context.query, ^value)
      assert expression_bindings(query.select.expr) == [2]
    end

    test "selects an aggregate with no load into the aggregates map", context do
      aggregate = %{context.ref.attribute | name: :aggregate_0, load: nil}

      {:ok, query} =
        AshSql.Aggregate.add_aggregates(select_none(Ticket), [aggregate], Ticket, true, 0)

      assert {:%{}, _, [aggregates: aggregates]} = query.select.expr
      assert selected_keys(aggregates) == [:aggregate_0]
    end

    test "selects a resource aggregate into its load field", context do
      aggregate = %{context.ref.attribute | name: :aggregate_0, load: :assignee_name}

      {:ok, query} =
        AshSql.Aggregate.add_aggregates(select_none(Ticket), [aggregate], Ticket, true, 0)

      assert selected_keys(query.select.expr) == [:assignee_name]
    end

    test "same-named aggregate definitions retain their separate filtered joins", context do
      aggregate = context.ref.attribute
      other = %{aggregate | query: Ash.Query.filter(aggregate.query, id == 2)}
      {:ok, query} = AshSql.Aggregate.add_aggregates(context.query, [other], Ticket, false, 0)

      for {ref, expected} <- [{context.ref, 2}, {%{context.ref | attribute: other}, 3}] do
        {value, _} = AshSql.Expr.dynamic_expr(query, ref, query.__ash_bindings__)
        selected = Ecto.Query.select(query, ^value)
        assert expression_bindings(selected.select.expr) == [expected]
      end
    end

    test "the same aggregate at another attachment path does not replace the root binding",
         context do
      {:ok, query} =
        AshSql.Aggregate.add_aggregates(
          context.query,
          [context.ref.attribute],
          Ticket,
          false,
          0,
          {Ticket, [:peer]}
        )

      for {ref, expected} <- [
            {context.ref, 2},
            {%{context.ref | relationship_path: [:peer]}, 4}
          ] do
        {value, _} = AshSql.Expr.dynamic_expr(query, ref, query.__ash_bindings__)
        selected = Ecto.Query.select(query, ^value)
        assert expression_bindings(selected.select.expr) == [expected]
      end
    end
  end

  describe "aggregates that bypass multitenancy" do
    setup do
      {:ok, query} =
        Venue
        |> Ash.Query.for_read(:read, %{}, actor: %{id: 1}, tenant: "acme")
        |> Ash.Query.data_layer_query()

      %{query: query}
    end

    for {kind, opts} <- [count: [], exists: [], first: [field: :org]] do
      test "#{kind} aggregates read across tenants", %{query: query} do
        for {multitenancy, filtered?} <- [{[multitenancy: :bypass], false}, {[], true}] do
          aggregate = seats_aggregate(unquote(kind), unquote(kind), multitenancy ++ unquote(opts))
          {:ok, query} = AshSql.Aggregate.add_aggregates(query, [aggregate], Venue, true, 0)

          assert "acme" in bound_values(query) == filtered?
        end
      end
    end

    test "aggregates read across tenants apart from those on the same path that don't",
         %{query: query} do
      everyone = seats_aggregate(:everyone, :count, multitenancy: :bypass)
      tenant = seats_aggregate(:tenant, :count)

      {:ok, query} = AshSql.Aggregate.add_aggregates(query, [everyone, tenant], Venue, true, 0)

      refute "acme" in bound_values(aggregate_join(query, :everyone))
      assert "acme" in bound_values(aggregate_join(query, :tenant))
    end

    test "exists aggregate references read across tenants", %{query: query} do
      for {multitenancy, filtered?} <- [{[multitenancy: :bypass], false}, {[], true}] do
        ref = %Ash.Query.Ref{
          attribute: seats_aggregate(:any_seats, :exists, multitenancy),
          resource: Venue
        }

        {exists, _} = AshSql.Expr.dynamic_expr(query, ref, query.__ash_bindings__)

        assert "acme" in bound_values(Ecto.Query.where(query, ^exists)) == filtered?
      end
    end

    # Aggregates referenced in filters have no tenant of their own.
    test "unrelated aggregates read in the query's tenant unless they bypass it",
         %{query: query} do
      for {multitenancy, filtered?} <- [{[multitenancy: :bypass], false}, {[], true}] do
        {:ok, aggregate} =
          Ash.Query.Aggregate.new(Venue, :seats, :count, [resource: Seat] ++ multitenancy)

        {:ok, query} = AshSql.Aggregate.add_aggregates(query, [aggregate], Venue, true, 0)

        assert "acme" in bound_values(query) == filtered?
      end
    end

    test "unrelated exists aggregate references read in the query's tenant unless they bypass it",
         %{query: query} do
      for {multitenancy, filtered?} <- [{[multitenancy: :bypass], false}, {[], true}] do
        {:ok, aggregate} =
          Ash.Query.Aggregate.new(
            Venue,
            :any_seats,
            :exists,
            [resource: Seat, query: [filter: [org: "other"]]] ++ multitenancy
          )

        ref = %Ash.Query.Ref{attribute: aggregate, resource: Venue}
        {exists, _} = AshSql.Expr.dynamic_expr(query, ref, query.__ash_bindings__)
        values = bound_values(Ecto.Query.where(query, ^exists))

        assert "other" in values
        assert "acme" in values == filtered?
      end
    end
  end

  describe "distinct wrapped in a join" do
    test "a sort by an already loaded aggregate joins the aggregate in the outer query" do
      {:ok, aggregate} = Ash.Query.Aggregate.new(Venue, :seat_count, :count, path: [:seats])

      {:ok, query} =
        Venue |> Ash.Query.for_read(:read, %{}, actor: %{id: 1}) |> Ash.Query.data_layer_query()

      {:ok, query} = AshSql.Aggregate.add_aggregates(query, [aggregate], Venue, true, 0)

      {:ok, query} =
        query
        |> Map.update!(:__ash_bindings__, &Map.put(&1, :sort, [{aggregate, :asc}]))
        |> AshSql.Distinct.distinct([id: :asc], Venue)

      assert [%{source: %Ecto.SubQuery{}}, %{as: outer_aggregate}] = query.joins
      assert [%{expr: [asc: sort]}] = query.order_bys
      assert expression_bindings(sort) == [outer_aggregate]
    end
  end

  describe "min and max aggregates over a relationship" do
    for kind <- [:min, :max] do
      test "#{kind} is read without a `GROUP BY`" do
        query = add_venue_aggregates([seats_aggregate(:seat, unquote(kind), field: :id)])

        assert group_by_count(aggregate_join(query, :seat)) == 0
        assert filtered_join?(aggregate_join(query, :seat).source)
      end
    end

    test "each is joined separately from the other aggregates, which stay grouped" do
      query =
        add_venue_aggregates([
          seats_aggregate(:last, :max, field: :id),
          seats_aggregate(:last_other, :max, field: :id, query: [filter: [org: "other"]]),
          seats_aggregate(:count, :count),
          seats_aggregate(:other_count, :count, query: [filter: [org: "other"]])
        ])

      assert length(query.joins) == 3
      assert group_by_count(aggregate_join(query, :last)) == 0
      assert group_by_count(aggregate_join(query, :last_other)) == 0

      refute "other" in bound_values(aggregate_join(query, :last))
      assert "other" in bound_values(aggregate_join(query, :last_other))

      assert aggregate_join(query, :count) == aggregate_join(query, :other_count)
      assert group_by_count(aggregate_join(query, :count)) == 1
    end

    test "stays grouped when an index cannot answer it" do
      for opts <- [[field: :next_id], [field: :id, query: [filter: [venue: [id: 1]]]]] do
        query = add_venue_aggregates([seats_aggregate(:last, :max, opts)])

        assert group_by_count(aggregate_join(query, :last)) == 1
      end
    end

    test "stays grouped over a to-one relationship" do
      {:ok, aggregate} =
        Ash.Query.Aggregate.new(Ticket, :last, :max, path: [:assignee], field: :id)

      {:ok, query} =
        AshSql.Aggregate.add_aggregates(select_none(Ticket), [aggregate], Ticket, true, 0)

      assert group_by_count(aggregate_join(query, :last)) == 1
    end

    test "a relationship with a limit keeps folding its limited rows" do
      aggregates =
        for {name, kind} <- [first: :min, last: :max] do
          {:ok, aggregate} =
            Ash.Query.Aggregate.new(Venue, name, kind,
              path: [:first_seats],
              field: :id,
              tenant: "acme"
            )

          aggregate
        end

      query = add_venue_aggregates(aggregates)

      assert [join] = query.joins
      assert group_by_count(join) == 1
    end
  end

  defp add_venue_aggregates(aggregates) do
    {:ok, query} =
      AshSql.Aggregate.add_aggregates(select_none(Venue), aggregates, Venue, true, 0)

    query
  end

  defp group_by_count(%Ecto.Query.JoinExpr{source: source}), do: group_by_count(source)
  defp group_by_count(%Ecto.SubQuery{query: query}), do: group_by_count(query)

  defp group_by_count(%Ecto.Query{} = query),
    do: length(query.group_bys) + group_by_count(query.from.source)

  defp group_by_count(_), do: 0

  defp seats_aggregate(name, kind, opts \\ []) do
    {:ok, aggregate} =
      Ash.Query.Aggregate.new(Venue, name, kind, [path: [:seats], tenant: "acme"] ++ opts)

    aggregate
  end

  defp aggregate_join(query, name) do
    {binding, _} =
      Enum.find(query.__ash_bindings__.bindings, fn {_, binding} ->
        Enum.any?(binding[:aggregates] || [], &(&1.name == name))
      end)

    Enum.find(query.joins, &(&1.as == binding))
  end

  # Every value bound in a query, including in its joins and subqueries.
  defp bound_values(%Ecto.SubQuery{query: query}), do: bound_values(query)

  defp bound_values(%Ecto.Query.JoinExpr{} = join) do
    expr_values(join) ++ expr_values(join.on) ++ bound_values(join.source)
  end

  defp bound_values(%Ecto.Query{} = query) do
    bound_values(query.from.source) ++
      Enum.flat_map(query.joins, &bound_values/1) ++
      Enum.flat_map([query.select | query.wheres], &expr_values/1)
  end

  defp bound_values(_), do: []

  defp expr_values(%{params: params} = expr) do
    Enum.map(params || [], &elem(&1, 0)) ++
      Enum.flat_map(Map.get(expr, :subqueries, []), &bound_values/1)
  end

  defp expr_values(_), do: []

  defp expression_bindings(expr) do
    expr
    |> Macro.prewalk([], fn
      {:as, _, [binding]} = ast, bindings -> {ast, [binding | bindings]}
      ast, bindings -> {ast, bindings}
    end)
    |> elem(1)
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp filtered_join?(%Ecto.SubQuery{query: query}), do: filtered_join?(query)
  defp filtered_join?(%{wheres: [_ | _]}), do: true
  defp filtered_join?(%{from: %{source: %Ecto.SubQuery{query: query}}}), do: filtered_join?(query)
  defp filtered_join?(_), do: false

  defp selected_keys({:%{}, _, fields}), do: fields |> Keyword.keys() |> Enum.sort()

  defp select_none(resource) do
    {:ok, query} =
      resource
      |> Ash.Query.for_read(:read, %{}, actor: %{id: 1})
      |> Ash.Query.data_layer_query()

    Ecto.Query.select(query, %{})
  end

  defp selected_bindings(query) do
    query.select.expr
    |> Macro.prewalk([], fn
      {:as, _, [binding]} = ast, bindings -> {ast, [binding | bindings]}
      ast, bindings -> {ast, bindings}
    end)
    |> elem(1)
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp normalize(aggregates, query \\ nil, root_data \\ nil) do
    query = query || AshSql.Bindings.default_bindings(%Ecto.Query{}, Post, __MODULE__)
    AshSql.Aggregate.Common.normalize(query, aggregates, Post, root_data)
  end
end
