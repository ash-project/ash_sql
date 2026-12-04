# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSql.Join do
  @moduledoc false
  import Ecto.Query, only: [from: 2, subquery: 1]

  require Ash.Query

  alias Ash.Query.{Not, Ref}

  @known_inner_join_operators [
    Ash.Query.Operator.Eq,
    Ash.Query.Operator.GreaterThan,
    Ash.Query.Operator.GreaterThanOrEqual,
    Ash.Query.Operator.In,
    Ash.Query.Operator.LessThanOrEqual,
    Ash.Query.Operator.LessThan,
    Ash.Query.Operator.NotEq
  ]

  @known_inner_join_functions [
    Ash.Query.Function.Ago,
    Ash.Query.Function.Contains,
    Ash.Query.Function.At,
    Ash.Query.Function.DateAdd,
    Ash.Query.Function.DateTimeAdd,
    Ash.Query.Function.FromNow,
    Ash.Query.Function.GetPath,
    Ash.Query.Function.Length,
    Ash.Query.Function.Minus,
    Ash.Query.Function.Round,
    Ash.Query.Function.StringDowncase,
    Ash.Query.Function.StringEndsWith,
    Ash.Query.Function.StringJoin,
    Ash.Query.Function.StringLength,
    Ash.Query.Function.StringSplit,
    Ash.Query.Function.StringStartsWith,
    Ash.Query.Function.StringTrim
  ]

  def join_all_relationships(
        query,
        filter,
        opts \\ [],
        relationship_paths \\ nil,
        path \\ [],
        source \\ nil,
        sort? \\ true,
        join_filters \\ nil,
        parent_bindings \\ nil,
        no_inner_join? \\ false
      )

  # simple optimization for common cases
  def join_all_relationships(
        query,
        filter,
        _opts,
        relationship_paths,
        _path,
        _source,
        _sort?,
        _join_filters,
        _parent_bindings,
        _no_inner_join?
      )
      when is_nil(relationship_paths) and filter in [nil, true, false] do
    {:ok, query}
  end

  def join_all_relationships(
        query,
        filter,
        opts,
        relationship_paths,
        path,
        source,
        sort?,
        join_filters,
        parent_query,
        no_inner_join?
      ) do
    do_join_all_relationships(
      query,
      filter,
      opts,
      relationship_paths,
      path,
      source,
      sort?,
      join_filters,
      parent_query,
      no_inner_join?,
      nil
    )
  end

  defp do_join_all_relationships(
         query,
         filter,
         opts,
         relationship_paths,
         path,
         source,
         sort?,
         join_filters,
         parent_query,
         no_inner_join?,
         aggregates_by_path
       ) do
    no_inner_join? = left_join_only?(query, opts, no_inner_join?)

    case join_parent_paths(query, filter, relationship_paths) do
      {:ok, query} ->
        relationship_paths =
          relationship_paths ||
            filter
            |> Ash.Filter.relationship_paths()
            |> to_joins(filter, query.__ash_bindings__.resource)

        # Add parent relationship paths from relationship filters with parent expressions
        # But only if we haven't already processed them (to avoid infinite recursion)
        {query, relationship_paths} =
          if query.__ash_bindings__[:processed_parent_paths] do
            {query, relationship_paths}
          else
            parent_relationship_paths =
              extract_parent_paths_from_exists_relationships(
                filter,
                query.__ash_bindings__.resource
              )

            updated_query = put_in(query.__ash_bindings__[:processed_parent_paths], true)
            {updated_query, relationship_paths ++ parent_relationship_paths}
          end

        aggregates_by_path =
          aggregates_by_path ||
            if Enum.any?(relationship_paths, &match?({_join_type, [_ | _]}, &1)) do
              aggregates_by_path(filter)
            end

        Enum.reduce_while(relationship_paths, {:ok, query}, fn
          {_join_type, []}, {:ok, query} ->
            {:cont, {:ok, query}}

          {join_type, [relationship | rest_rels]}, {:ok, query} ->
            join_type =
              if no_inner_join? do
                :left
              else
                join_type
              end

            source = source || relationship.source

            current_path = path ++ [relationship]

            current_join_type = join_type

            look_for_join_types =
              case join_type do
                :left ->
                  [:left, :inner]

                :inner ->
                  [:left, :inner]

                other ->
                  [other]
              end

            binding =
              get_binding(source, Enum.map(current_path, & &1.name), query, look_for_join_types)

            # We can't reuse joins if we're adding filters/have a separate parent binding
            if is_nil(join_filters) && is_nil(parent_query) && binding do
              full_path = Enum.map(current_path, & &1.name)
              used_aggregates = Map.get(aggregates_by_path, full_path, [])

              case AshSql.Aggregate.add_aggregates(
                     query,
                     used_aggregates,
                     relationship.destination,
                     false,
                     binding,
                     {query.__ash_bindings__.resource, full_path}
                   ) do
                {:ok, query} ->
                  case do_join_all_relationships(
                         query,
                         filter,
                         opts,
                         [{join_type, rest_rels}],
                         current_path,
                         source,
                         sort?,
                         nil,
                         nil,
                         false,
                         aggregates_by_path
                       ) do
                    {:ok, query} ->
                      {:cont, {:ok, query}}

                    {:error, error} ->
                      {:halt, {:error, error}}
                  end

                {:error, error} ->
                  {:halt, {:error, error}}
              end
            else
              case join_relationship(
                     query,
                     relationship,
                     Enum.map(path, & &1.name),
                     current_join_type,
                     source,
                     aggregates_by_path,
                     sort?,
                     join_filters[Enum.map(current_path, & &1.name)]
                   ) do
                {:ok, joined_query, _binding} ->
                  joined_query_with_distinct = add_distinct(relationship, join_type, joined_query)

                  case do_join_all_relationships(
                         joined_query_with_distinct,
                         filter,
                         opts,
                         [{join_type, rest_rels}],
                         current_path,
                         source,
                         sort?,
                         join_filters,
                         Map.update!(
                           joined_query_with_distinct,
                           :__ash_bindings__,
                           fn ash_bindings ->
                             Map.put(
                               ash_bindings,
                               :refs_at_path,
                               Enum.map(path, & &1.name) ++ [relationship.name]
                             )
                           end
                         ),
                         false,
                         aggregates_by_path
                       ) do
                    {:ok, query} ->
                      {:cont, {:ok, query}}

                    {:error, error} ->
                      {:halt, {:error, error}}
                  end

                {:error, error} ->
                  {:halt, {:error, error}}
              end
            end
        end)

      {:error, error} ->
        {:error, error}
    end
  end

  defp aggregates_by_path(filter) do
    filter
    |> Ash.Filter.used_aggregates(:*, true)
    |> Enum.group_by(&(&1.relationship_path || []), & &1.attribute)
    |> Map.new(fn {path, aggregates} -> {path, Enum.uniq(aggregates)} end)
  end

  @doc false
  def join_relationship_path(query, resource, relationship_path, join_filters) do
    relationships = relationship_path_to_relationships(resource, relationship_path)

    relationships
    |> Enum.reduce_while({:ok, query, [], %{}}, fn relationship, {:ok, query, path, bindings} ->
      full_path = path ++ [relationship.name]

      case join_relationship(
             query,
             relationship,
             path,
             :left,
             resource,
             %{},
             false,
             join_filters[full_path]
           ) do
        {:ok, query, binding} ->
          query = add_distinct(relationship, :left, query)
          {:cont, {:ok, query, full_path, Map.put(bindings, full_path, binding)}}

        {:error, error} ->
          {:halt, {:error, error}}
      end
    end)
    |> case do
      {:ok, query, _path, bindings} -> {:ok, query, bindings}
      {:error, error} -> {:error, error}
    end
  end

  defp with_join_binding({:ok, query}, binding), do: {:ok, query, binding}
  defp with_join_binding({:error, error}, _binding), do: {:error, error}

  @doc false
  def left_join_only?(query, opts, explicit?) do
    explicit? || query.__ash_bindings__.context[:data_layer][:no_inner_join?] ||
      opts[:left_only?] || false
  end

  @doc false
  def parent_expr(filter) do
    filter
    |> Ash.Filter.map(fn
      %Ash.Query.Parent{expr: expr} ->
        {:halt, expr}

      %Ash.Query.Ref{} ->
        nil

      %Ash.Query.Exists{} ->
        nil

      other ->
        other
    end)
  end

  defp join_parent_paths(query, filter, nil) do
    case query.__ash_bindings__[:lateral_join_source_query] do
      nil ->
        {:ok, query}

      lateral_join_source_query ->
        # Two or more parent to-many paths joined onto the source cartesian-product
        # rows. Keep those joins inside a correlated EXISTS instead.
        case maybe_join_parent_expr(lateral_join_source_query, filter) do
          {:ok, lateral_join_source_query} ->
            {:ok,
             put_in(query.__ash_bindings__.lateral_join_source_query, lateral_join_source_query)
             |> Map.update!(:__ash_bindings__, fn bindings ->
               Map.put(
                 bindings,
                 :parent_bindings,
                 Map.put(lateral_join_source_query.__ash_bindings__, :parent?, true)
               )
             end)}

          {:error, error} ->
            {:error, error}
        end
    end
  end

  defp join_parent_paths(query, _filter, _relationship_paths) do
    {:ok, query}
  end

  # Skip joining parent() paths onto `query` when that would cartesian-product to-many lists.
  @doc false
  def maybe_join_parent_expr(query, destination_filter, opts \\ []) do
    source =
      case opts[:path] do
        [_ | _] = path -> List.last(path).destination
        _ -> query.__ash_bindings__.resource
      end

    if cartesian_parent_join?(destination_filter, source) do
      {:ok, query}
    else
      join_all_relationships(
        query,
        Keyword.get(opts, :parent_expr, parent_expr(destination_filter)),
        opts[:join_opts] || [],
        opts[:relationship_paths],
        opts[:path] || [],
        opts[:source],
        Keyword.get(opts, :sort?, true),
        opts[:join_filters],
        opts[:parent_query],
        Keyword.get(opts, :no_inner_join?, false)
      )
    end
  end

  # When `maybe_join_parent_expr/3` skipped the parent joins, every statement that
  # references parent() is compiled together into one EXISTS over the source.
  @doc false
  def group_cartesian_parent_statements(statements, query) do
    with %{} = parent_bindings <- query.__ash_bindings__[:parent_bindings],
         {[_ | _] = parent_statements, rest} <- Enum.split_with(statements, &parent_ref?/1),
         true <-
           cartesian_parent_join?(and_all(parent_statements), parent_source(parent_bindings)) do
      [{:parent_source_exists, and_all(parent_statements)} | rest]
    else
      _ -> statements
    end
  end

  # EXISTS (SELECT 1 FROM source s JOIN <parent paths> WHERE s.pk = <source row>.pk AND filter)
  #
  # The filter is compiled from the destination with its bindings swapped: destination refs
  # resolve to `parent_as` the outer query, and parent() refs resolve to `as` inside the subquery.
  @doc false
  def parent_source_exists_expr(query, filter) do
    bindings = query.__ash_bindings__
    parent_bindings = bindings.parent_bindings
    source = parent_source(parent_bindings)
    parent_expr = parent_expr(filter)

    with {:ok, source_query} <-
           source
           |> Ash.Query.new()
           |> Ash.Query.set_tenant(bindings.context[:private][:tenant])
           |> Ash.Query.set_context(%{data_layer: %{start_bindings_at: bindings.current + 1}})
           |> Ash.Query.data_layer_query(),
         source_query =
           put_in(
             source_query.__ash_bindings__[:parent_bindings],
             parent_bindings[:parent_bindings]
           ),
         {:ok, source_query} <- join_all_relationships(source_query, parent_expr),
         {:ok, source_query} <-
           AshSql.Aggregate.add_aggregates(
             source_query,
             Ash.Filter.used_aggregates(parent_expr, []),
             source,
             false,
             source_query.__ash_bindings__.root_binding
           ) do
      inner_bindings =
        bindings
        |> Map.merge(%{
          parent?: true,
          location: :filter,
          current: source_query.__ash_bindings__.current,
          parent_bindings: Map.put(source_query.__ash_bindings__, :parent_is_parent_as?, false)
        })

      {dynamic, acc} =
        AshSql.Expr.dynamic_expr(
          %{query | __ash_bindings__: inner_bindings},
          filter,
          inner_bindings
        )

      root_binding = source_query.__ash_bindings__.root_binding

      source_query =
        source
        |> Ash.Resource.Info.primary_key()
        |> Enum.reduce(source_query, fn pk, source_query ->
          source_row_binding =
            AshSql.Expr.ref_binding(
              %Ref{
                attribute: Ash.Resource.Info.attribute(source, pk),
                relationship_path: [],
                resource: source
              },
              parent_bindings
            )

          from(row in source_query,
            where: field(as(^root_binding), ^pk) == field(parent_as(^source_row_binding), ^pk)
          )
        end)
        |> Ecto.Query.where(^dynamic)
        |> Ecto.Query.exclude(:select)
        |> Ecto.Query.exclude(:distinct)

      {Ecto.Query.dynamic(exists(source_query)), acc}
    else
      {:error, error} -> raise Ash.Error.to_ash_error(error)
    end
  end

  @doc false
  def hydrated_relationship_filter(%{filter: nil}), do: nil

  def hydrated_relationship_filter(relationship) do
    case Ash.Filter.hydrate_refs(relationship.filter, %{
           resource: relationship.destination,
           parent_stack: [relationship.source]
         }) do
      {:ok, filter} -> filter
      _ -> relationship.filter
    end
  end

  defp parent_source(parent_bindings) do
    Ash.Resource.Info.related(parent_bindings.resource, parent_bindings[:refs_at_path] || [])
  end

  defp parent_ref?(statement) do
    !!Ash.Filter.find(statement, &match?(%Ash.Query.Parent{}, &1))
  end

  defp and_all(statements) do
    Enum.reduce(statements, &Ash.Query.BooleanExpression.optimized_new(:and, &2, &1))
  end

  defp cartesian_parent_join?(filter, _parent_resource)
       when is_nil(filter) or filter in [true, false] do
    false
  end

  defp cartesian_parent_join?(filter, parent_resource) do
    filter
    |> parent_expr()
    |> Ash.Filter.relationship_paths()
    |> Enum.reject(&(&1 == []))
    |> Enum.uniq()
    |> Enum.filter(&to_many_in_path?(parent_resource, &1))
    |> length()
    |> Kernel.>=(2)
  end

  defp to_many_in_path?(_resource, []), do: false

  defp to_many_in_path?(resource, [name | rest]) do
    case Ash.Resource.Info.relationship(resource, name) do
      %{cardinality: :many} -> true
      %{destination: dest} -> to_many_in_path?(dest, rest)
      _ -> false
    end
  end

  defp to_joins(paths, filter, resource) do
    paths
    |> Enum.reject(&(&1 == []))
    |> Enum.map(fn path ->
      if can_inner_join?(path, filter) do
        {:inner,
         relationship_path_to_relationships(
           resource,
           path
         )}
      else
        {:left,
         relationship_path_to_relationships(
           resource,
           path
         )}
      end
    end)
  end

  defp extract_parent_paths_from_exists_relationships(filter, resource) do
    # Use flat_map to accumulate parent paths from exists expressions
    parent_paths =
      Ash.Filter.flat_map(filter, fn
        %Ash.Query.Exists{at_path: at_path, path: [first_rel_name | _rest]} = _exists ->
          resource = Ash.Resource.Info.related(resource, at_path)
          # Get the first relationship
          relationship = Ash.Resource.Info.relationship(resource, first_rel_name)

          # Cartesian parent paths are joined inside the EXISTS instead, see `parent_source_exists_expr/2`
          if relationship && relationship.filter &&
               !cartesian_parent_join?(hydrated_relationship_filter(relationship), resource) do
            # Extract parent expressions from the relationship filter
            extract_parent_refs_from_filter(relationship.filter)
          else
            []
          end

        _other ->
          []
      end)

    # Convert to relationship path tuples and return
    parent_paths
    |> Enum.uniq()
    |> Enum.map(fn path ->
      relationships = relationship_path_to_relationships(resource, path)
      {:left, relationships}
    end)
  end

  defp extract_parent_refs_from_filter(filter) do
    # Use flat_map to accumulate relationship paths from parent expressions
    Ash.Filter.flat_map(filter, fn
      %Ash.Query.Parent{expr: expr} = _parent ->
        # Extract refs from parent expression
        expr
        |> Ash.Filter.list_refs()
        |> Enum.map(& &1.relationship_path)
        |> Enum.reject(&Enum.empty?/1)

      _other ->
        []
    end)
    |> Enum.uniq()
  end

  def relationship_path_to_relationships(resource, path, acc \\ [])
  def relationship_path_to_relationships(_resource, [], acc), do: Enum.reverse(acc)

  def relationship_path_to_relationships(resource, [name | rest], acc) do
    relationship = Ash.Resource.Info.relationship(resource, name)

    if !relationship do
      raise "no such relationship #{inspect(resource)}.#{name}"
    end

    case Map.get(relationship, :through) do
      through_path when is_list(through_path) ->
        relationships = relationship_path_to_relationships(resource, through_path, [])
        destination = Map.get(List.last(relationships) || relationship, :destination)
        relationship_path_to_relationships(destination, rest, Enum.reverse(relationships) ++ acc)

      _ ->
        relationship_path_to_relationships(relationship.destination, rest, [relationship | acc])
    end
  end

  def related_subquery(
        relationship,
        root_query,
        opts \\ []
      ) do
    on_parent_expr = Keyword.get(opts, :on_parent_expr, & &1)
    on_subquery = Keyword.get(opts, :on_subquery, & &1)
    filter = Keyword.get(opts, :filter, nil)
    filter_subquery? = Keyword.get(opts, :filter_subquery?, false)
    skip_distinct_for_first_rel? = Keyword.get(opts, :skip_distinct_for_first_rel?, false)

    with {:ok, query} <- related_query(relationship, root_query, opts) do
      has_parent_expr? =
        opts[:require_lateral?] ||
          !!query.__ash_bindings__.context[:data_layer][:has_parent_expr?] ||
          not is_nil(query.limit) ||
          not is_nil(query.offset)

      query =
        if has_parent_expr? do
          on_parent_expr.(query)
        else
          query
        end

      query =
        if skip_distinct_for_first_rel? do
          Map.update!(query, :__ash_bindings__, &Map.put(&1, :skip_distinct_for_first_rel?, true))
        else
          query
        end

      query = on_subquery.(query)

      query = limit_from_many(query, relationship, filter, filter_subquery?, opts)

      query =
        cond do
          opts[:return_subquery?] ->
            subquery(query)

          Enum.empty?(query.joins) && Enum.empty?(query.order_bys) && Enum.empty?(query.wheres) &&
            Enum.empty?(query.group_bys) && is_nil(query.limit) &&
              !prefix_varies_by_tenant?(relationship, query) ->
            query

          opts[:join_binding] && !has_parent_expr? &&
            !prefix_varies_by_tenant?(relationship, query) &&
              where_only_join_query?(query, opts[:join_binding]) ->
            # Joined directly, its `where`s become the join's `ON` conditions,
            # instead of a subquery that has to select every column.
            query

          true ->
            from(row in subquery(query), as: ^(opts[:start_bindings_at] || 0))
            |> AshSql.Bindings.default_bindings(
              relationship.destination,
              query.__ash_bindings__.sql_behaviour
            )
            |> AshSql.Bindings.merge_expr_accumulator(
              query.__ash_bindings__.expression_accumulator
            )
            |> Map.update!(
              :__ash_bindings__,
              fn bindings ->
                bindings
                |> Map.put(:current, query.__ash_bindings__.current)
                |> put_in([:context, :data_layer], %{
                  has_parent_expr?: has_parent_expr?
                })
              end
            )
        end

      {:ok, query}
    end
  end

  defp prefix_varies_by_tenant?(%{destination: destination}, query) do
    Ash.Resource.Info.multitenancy_strategy(destination) == :context &&
      is_nil(query.__ash_bindings__.sql_behaviour.schema(destination))
  end

  # Ecto only allows a query with nothing but `where`s to be joined directly, and
  # the `ON` clause it moves them into can't carry subqueries.
  defp where_only_join_query?(query, join_binding) do
    match?(
      %{
        joins: [],
        order_bys: [],
        group_bys: [],
        havings: [],
        limit: nil,
        offset: nil,
        distinct: nil,
        windows: [],
        combinations: [],
        with_ctes: nil,
        lock: nil,
        from: %{as: ^join_binding, source: {source, _}}
      }
      when is_binary(source),
      query
    ) && Enum.all?(query.wheres, &(&1.subqueries == []))
  end

  @doc false
  def related_ash_query(relationship, query, opts \\ []) do
    filter = Keyword.get(opts, :filter, nil)
    filter_subquery? = Keyword.get(opts, :filter_subquery?, false)
    parent_resources = Keyword.get(opts, :parent_stack, [relationship.source])
    source_query = opts[:source_query]

    read_action = get_read_action(relationship)

    context = Map.delete(query.__ash_bindings__.context, :data_layer)

    tenant = (source_query && source_query.tenant) || context[:private][:tenant]

    relationship.destination
    |> Ash.Query.new()
    |> Ash.Query.set_context(context)
    |> Ash.Query.set_context(%{data_layer: %{in_group?: !!opts[:in_group?]}})
    |> Ash.Query.set_context(%{
      data_layer: %{
        table: nil,
        start_bindings_at: opts[:start_bindings_at] || 0
      }
    })
    |> then(fn query ->
      if source_query do
        # Rebuild the relationship's action scope on a fresh query. The source
        # aggregate query already combines action and aggregate filters.
        query
        |> Ash.Query.set_context(source_query.context)
        |> Ash.Query.set_domain(source_query.domain || query.domain)
      else
        query
      end
    end)
    |> Ash.Query.set_context(relationship.context)
    |> Ash.Query.do_filter(relationship.filter, parent_stack: parent_resources)
    |> then(fn query ->
      if (Map.get(relationship, :from_many?) || not is_nil(Map.get(relationship, :limit))) &&
           filter_subquery? do
        query
      else
        Ash.Query.do_filter(query, filter, parent_stack: parent_resources)
      end
    end)
    |> Ash.Query.do_filter(opts[:apply_filter], parent_stack: parent_resources)
    |> then(fn query ->
      if query.__validated_for_action__ == read_action.name do
        query
      else
        Ash.Query.for_read(
          query,
          read_action.name,
          Map.get(relationship, :read_action_arguments, %{}),
          actor: context[:private][:actor],
          tenant: tenant
        )
      end
    end)
    |> Ash.Query.unset([:distinct, :select, :limit, :offset])
    |> handle_attribute_multitenancy(tenant, read_action)
    |> hydrate_refs(context[:private][:actor])
  end

  defp related_query(relationship, query, opts) do
    sort? = Keyword.get(opts, :sort?, false)

    related_ash_query(relationship, query, opts)
    |> then(fn query ->
      if sort? do
        query
        |> Ash.Query.unset(:sort)
        |> Ash.Query.sort(relationship.sort || query.sort)
      else
        query
        |> Ash.Query.unset(:sort)
      end
    end)
    |> then(fn query ->
      if is_nil(Map.get(relationship, :offset)) do
        query
      else
        Ash.Query.offset(query, relationship.offset)
      end
    end)
    |> set_has_parent_expr_context(relationship)
    |> bind_root_to_join(opts)
    |> case do
      %{valid?: true} = related_query ->
        parent_bindings =
          query.__ash_bindings__
          |> Map.put(:refs_at_path, List.wrap(opts[:refs_at_path]))
          |> then(fn bindings ->
            if opts[:skip_distinct_for_first_rel?] do
              Map.put(bindings, :skip_distinct_for_first_rel?, true)
            else
              bindings
            end
          end)

        Ash.Query.data_layer_query(
          Ash.Query.set_context(related_query, %{
            data_layer: %{
              parent_bindings: parent_bindings
            }
          })
        )
        |> case do
          {:ok, ecto_query} ->
            ecto_query =
              if opts[:skip_distinct_for_first_rel?] do
                Map.update!(
                  ecto_query,
                  :__ash_bindings__,
                  &Map.put(&1, :skip_distinct_for_first_rel?, true)
                )
              else
                ecto_query
              end

            {:ok,
             ecto_query
             |> set_join_prefix(query, relationship.destination)
             |> Ecto.Query.exclude(:select)}

          {:error, error} ->
            {:error, error}
        end

      %{errors: errors} ->
        {:error, errors}
    end
  end

  @doc false
  def context_multitenancy(query) do
    case query.context do
      %{private: %{multitenancy: multitenancy}} -> multitenancy
      %{multitenancy: multitenancy} -> multitenancy
      _ -> nil
    end
  end

  @doc false
  # Related queries take their multitenancy from the context of the query they're built
  # from, so an aggregate that bypasses multitenancy has to read its whole relationship
  # path from a query that bypasses it too.
  #
  # They take their tenant from it as well, so an aggregate that was given a tenant has to read
  # everything from a query in that tenant: its relationship path, its field, and what its filter
  # and sort refer to.
  def aggregate_multitenancy_query(query, aggregate_query) do
    query =
      if is_nil(aggregate_query.tenant) do
        query
      else
        update_in(
          query.__ash_bindings__.context,
          &Ash.Helpers.deep_merge_maps(&1, %{private: %{tenant: aggregate_query.tenant}})
        )
      end

    if context_multitenancy(aggregate_query) in [:bypass, :bypass_all] do
      bypass = %{private: %{multitenancy: :bypass_all}}

      update_in(query.__ash_bindings__.context, fn context ->
        context
        |> Ash.Helpers.deep_merge_maps(%{shared: bypass})
        |> Ash.Helpers.deep_merge_maps(bypass)
      end)
    else
      query
    end
  end

  @doc false
  # The tenant an aggregate is read in, as its resource sees it: the aggregate's when it was
  # given one, and the tenant of the query it is added to when it was not.
  def aggregate_to_tenant(query, aggregate_query) do
    case aggregate_query.tenant || query.__ash_bindings__.context[:private][:tenant] do
      nil -> nil
      tenant -> Ash.ToTenant.to_tenant(tenant, aggregate_query.resource)
    end
  end

  @doc false
  def aggregate_in_other_tenant?(query, %{query: %Ash.Query{tenant: tenant} = aggregate_query})
      when not is_nil(tenant) do
    case query.__ash_bindings__.context[:private][:tenant] do
      nil ->
        true

      query_tenant ->
        Ash.ToTenant.to_tenant(tenant, aggregate_query.resource) !=
          Ash.ToTenant.to_tenant(query_tenant, aggregate_query.resource)
    end
  end

  def aggregate_in_other_tenant?(_query, _aggregate), do: false

  @doc false
  def handle_attribute_multitenancy(query, tenant, read_action \\ nil) do
    multitenancy = context_multitenancy(query) || (read_action && read_action.multitenancy)

    if tenant && Ash.Resource.Info.multitenancy_strategy(query.resource) == :attribute &&
         multitenancy not in [:bypass, :bypass_all] do
      multitenancy_attribute = Ash.Resource.Info.multitenancy_attribute(query.resource)

      if multitenancy_attribute do
        {m, f, a} = Ash.Resource.Info.multitenancy_parse_attribute(query.resource)
        # Aggregate queries built from filter references don't have a tenant of their own.
        to_tenant = query.to_tenant || Ash.ToTenant.to_tenant(tenant, query.resource)
        attribute_value = apply(m, f, [to_tenant | a])

        query
        |> Ash.Query.set_tenant(tenant)
        |> Ash.Query.filter(^Ash.Expr.ref(multitenancy_attribute) == ^attribute_value)
      else
        query
      end
    else
      query
    end
  end

  @doc false
  def hydrate_refs(query, actor) do
    query.filter
    |> Ash.Expr.fill_template(
      actor: actor,
      tenant: query.to_tenant,
      args: %{},
      context: query.context
    )
    |> Ash.Filter.hydrate_refs(%{resource: query.resource})
    |> case do
      {:ok, result} -> %{query | filter: result}
      {:error, error} -> Ash.Query.add_error(query, error)
    end
  end

  defp limit_from_many(
         query,
         %{from_many?: true, destination: destination} = relationship,
         filter,
         filter_subquery?,
         opts
       ) do
    offset = Map.get(relationship, :offset)

    if filter_subquery? do
      inner_query =
        if offset do
          from(row in query, limit: 1, offset: ^offset)
        else
          from(row in query, limit: 1)
        end

      query =
        from(row in Ecto.Query.subquery(inner_query),
          as: ^query.__ash_bindings__.root_binding
        )
        |> Map.put(:__ash_bindings__, query.__ash_bindings__)
        |> AshSql.Bindings.default_bindings(
          destination,
          query.__ash_bindings__.sql_behaviour
        )

      {:ok, query} = AshSql.Filter.filter(query, filter, query.__ash_bindings__.resource)

      if opts[:select_star?] do
        from(row in Ecto.Query.exclude(query, :select), select: 1)
      else
        query
      end
    else
      if opts[:select_star?] do
        from(row in Ecto.Query.exclude(query, :select), select: 1)
      else
        query
      end
    end
  end

  defp limit_from_many(
         query,
         %{limit: limit, destination: destination} = relationship,
         filter,
         filter_subquery?,
         opts
       )
       when is_integer(limit) do
    # Check if query has parent expressions - if so, we can't wrap in a non-lateral subquery
    # because parent references won't resolve across the subquery boundary
    has_parent_expr? = !!query.__ash_bindings__.context[:data_layer][:has_parent_expr?]
    offset = Map.get(relationship, :offset)

    if filter_subquery? && !has_parent_expr? do
      # Wrap the limited query in a subquery, then apply filter on top
      inner_query =
        if offset do
          from(row in query, limit: ^limit, offset: ^offset)
        else
          from(row in query, limit: ^limit)
        end

      query =
        from(row in Ecto.Query.subquery(inner_query),
          as: ^query.__ash_bindings__.root_binding
        )
        |> Map.put(:__ash_bindings__, query.__ash_bindings__)
        |> AshSql.Bindings.default_bindings(
          destination,
          query.__ash_bindings__.sql_behaviour
        )

      {:ok, query} = AshSql.Filter.filter(query, filter, query.__ash_bindings__.resource)

      if opts[:select_star?] do
        from(row in Ecto.Query.exclude(query, :select), select: 1)
      else
        query
      end
    else
      # When has_parent_expr?, we can't wrap in a non-lateral subquery to apply
      # the limit, but the caller-supplied filter was skipped in related_query/3
      # and must still be applied here, or exists/2 would match any related row.
      {:ok, query} = AshSql.Filter.filter(query, filter, query.__ash_bindings__.resource)

      if opts[:select_star?] do
        from(row in Ecto.Query.exclude(query, :select), select: 1)
      else
        query
      end
    end
  end

  defp limit_from_many(query, _, _, _, opts) do
    if opts[:select_star?] do
      from(row in Ecto.Query.exclude(query, :select), select: 1)
    else
      query
    end
  end

  defp bind_root_to_join(query, opts) do
    if opts[:join_binding] && !opts[:require_lateral?] &&
         !query.context[:data_layer][:has_parent_expr?] do
      Ash.Query.set_context(query, %{data_layer: %{start_bindings_at: opts[:join_binding]}})
    else
      query
    end
  end

  defp set_has_parent_expr_context(query, relationship) do
    has_parent_expr? =
      Ash.Actions.Read.Relationships.has_parent_expr?(
        %{
          relationship
          | filter: query.filter,
            sort: query.sort
        },
        query.context,
        query.domain
      )

    Ash.Query.set_context(query, %{data_layer: %{has_parent_expr?: has_parent_expr?}})
  end

  def set_join_prefix(join_query, query, resource) do
    %{join_query | prefix: join_prefix(join_query, query, resource)}
  end

  defp join_prefix(base_query, query, resource) do
    if Ash.Resource.Info.multitenancy_strategy(resource) == :context do
      query.__ash_bindings__.sql_behaviour.schema(resource) ||
        Map.get(query, :__tenant__) ||
        Map.get(base_query, :__tenant__) ||
        base_query.prefix ||
        query.__ash_bindings__.sql_behaviour.repo(resource, :mutate).config()[
          :default_prefix
        ]
    else
      query.__ash_bindings__.sql_behaviour.schema(resource) ||
        query.__ash_bindings__.sql_behaviour.repo(resource, :mutate).config()[
          :default_prefix
        ]
    end
  end

  defp can_inner_join?(path, expr) do
    expr
    |> AshSql.Expr.split_statements(:and)
    |> Enum.any?(&known_inner_join_predicate_for_path_in_all_branches?(path, &1))
  end

  defp known_inner_join_predicate_for_path_in_all_branches?(path, expr) do
    expr
    |> AshSql.Expr.split_statements(:or)
    |> case do
      [expr] ->
        case AshSql.Expr.split_statements(expr, :and) do
          [expr] ->
            known_predicates_only_containing?(path, expr)

          many ->
            Enum.any?(many, &known_inner_join_predicate_for_path_in_all_branches?(path, &1))
        end

      branches ->
        Enum.all?(branches, &can_inner_join?(path, &1))
    end
  end

  defp known_predicates_only_containing?(path, %Not{expression: expression}) do
    known_predicates_only_containing?(path, expression)
  end

  defp known_predicates_only_containing?(path, %struct{
         __operator__?: true,
         left: left,
         right: right
       })
       when struct in @known_inner_join_operators do
    Enum.any?([left, right], &known_predicates_only_containing?(path, &1))
  end

  defp known_predicates_only_containing?(path, %struct{
         __function__?: true,
         arguments: arguments
       })
       when struct in @known_inner_join_functions do
    Enum.any?(arguments, &known_predicates_only_containing?(path, &1))
  end

  defp known_predicates_only_containing?(path, %Ref{relationship_path: path}) do
    true
  end

  defp known_predicates_only_containing?(_, _), do: false

  @doc false
  def get_binding(resource, candidate_path, %{__ash_bindings__: _} = query, types) do
    types = List.wrap(types)

    Enum.find_value(query.__ash_bindings__.bindings, fn
      {binding, %{path: path, source: source, type: type}} ->
        if type in types &&
             Ash.Resource.Info.synonymous_relationship_paths?(
               resource,
               path,
               candidate_path,
               source
             ) do
          binding
        end

      _ ->
        nil
    end)
  end

  def get_binding(_, _, _, _), do: nil

  defp add_distinct(relationship, _join_type, joined_query) do
    # Skip distinct for first relationship in aggregate contexts
    skip_for_aggregate_first_rel? =
      Map.get(joined_query.__ash_bindings__, :skip_distinct_for_first_rel?, false) ||
        Map.get(
          joined_query.__ash_bindings__.context[:data_layer][:parent_bindings] || %{},
          :skip_distinct_for_first_rel?,
          false
        )

    if !joined_query.__ash_bindings__[:added_distinct?] &&
         !(joined_query.__ash_bindings__.in_group? ||
             joined_query.__ash_bindings__.context[:data_layer][:in_group?]) &&
         (relationship.cardinality == :many || Map.get(relationship, :from_many?)) &&
         !skip_for_aggregate_first_rel? &&
         !joined_query.distinct do
      sort = joined_query.__ash_bindings__[:sort] || []

      joined_query =
        Map.update!(joined_query, :__ash_bindings__, &Map.put(&1, :added_distinct?, true))

      {joined_query, distinct} =
        Enum.reduce(sort, {joined_query, []}, fn
          {attribute, direction}, {joined_query, distinct} when is_atom(attribute) ->
            {joined_query, [{attribute, direction} | distinct]}

          {%Ash.Query.Calculation{} = calculation, direction}, {joined_query, distinct} ->
            resource = joined_query.__ash_bindings__.resource

            {:ok, expression} =
              calculation.module
              |> Ash.Resource.Calculation.expression(calculation.opts, calculation.context)
              |> Ash.Filter.hydrate_refs(%{
                resource: resource,
                parent_stack: joined_query.__ash_bindings__[:parent_resources] || [],
                public?: false
              })

            filter = %Ash.Filter{resource: resource, expression: expression}
            used_aggregates = Ash.Filter.used_aggregates(expression, [])
            {:ok, joined_query} = AshSql.Join.join_all_relationships(joined_query, filter)

            {:ok, joined_query} =
              AshSql.Aggregate.add_aggregates(
                joined_query,
                used_aggregates,
                resource,
                false,
                joined_query.__ash_bindings__.root_binding
              )

            case AshSql.Expr.dynamic_expr(joined_query, expression, joined_query.__ash_bindings__) do
              {result, _} when is_atom(result) -> {joined_query, []}
              {dynamic_expr, _} -> {joined_query, [{dynamic_expr, direction} | distinct]}
            end

          _other, {joined_query, distinct} ->
            {joined_query, distinct}
        end)
        |> then(fn {joined_query, distinct} ->
          {joined_query,
           Enum.concat(
             Enum.reverse(distinct),
             Ash.Resource.Info.primary_key(joined_query.__ash_bindings__.resource)
           )}
        end)

      distinct = distinct |> AshSql.Sort.sanitize_sort()

      if joined_query.__ash_bindings__.sql_behaviour.multicolumn_distinct?() do
        from(row in joined_query,
          distinct: ^distinct
        )
      else
        from(row in joined_query, distinct: true)
      end
    else
      joined_query
    end
  end

  defp join_relationship(
         query,
         %{manual: {module, opts}} = relationship,
         path,
         kind,
         source,
         aggregates_by_path,
         sort?,
         apply_filter
       ) do
    full_path = path ++ [relationship.name]
    initial_ash_bindings = query.__ash_bindings__

    binding_data = %{type: kind, path: full_path, source: source}

    query = AshSql.Bindings.add_binding(query, binding_data)

    used_aggregates = Map.get(aggregates_by_path, full_path, [])

    with {:ok, relationship_destination} <-
           related_subquery(relationship, query,
             sort?: sort?,
             apply_filter?: apply_filter,
             refs_at_path: path
           ) do
      binding_kinds =
        case kind do
          :left ->
            [:left, :inner]

          :inner ->
            [:left, :inner]

          other ->
            [other]
        end

      current_binding =
        Enum.find_value(
          initial_ash_bindings.bindings,
          initial_ash_bindings.root_binding,
          fn {binding, data} ->
            if data.type in binding_kinds && data.path == path do
              binding
            end
          end
        )

      case apply(module, query.__ash_bindings__.sql_behaviour.manual_relationship_function(), [
             query,
             opts,
             current_binding,
             initial_ash_bindings.current,
             kind,
             relationship_destination
           ]) do
        {:ok, query} ->
          AshSql.Aggregate.add_aggregates(
            query,
            used_aggregates,
            relationship.destination,
            false,
            initial_ash_bindings.current,
            {query.__ash_bindings__.resource, full_path}
          )
          |> with_join_binding(initial_ash_bindings.current)

        {:error, query} ->
          {:error, query}
      end
    end
  rescue
    e in UndefinedFunctionError ->
      if e.function == query.__ash_bindings__.sql_behaviour.manual_relationship_function() do
        reraise """
                Cannot join to a manual relationship #{inspect(module)} that does not implement the `#{query.__ash_bindings__.sql_behaviour.manual_relationship_behaviour()}` behaviour.
                """,
                __STACKTRACE__
      else
        reraise e, __STACKTRACE__
      end
  end

  defp join_relationship(
         query,
         %{type: :many_to_many} = relationship,
         path,
         kind,
         source,
         aggregates_by_path,
         sort?,
         apply_filter
       ) do
    destination_filter =
      relationship.destination
      |> Ash.Query.do_filter(relationship.filter, parent_stack: [query.__ash_bindings__.resource])
      |> Map.get(:filter)

    parent_expr = parent_expr(destination_filter)

    used_parent_aggregates = Ash.Filter.used_aggregates(parent_expr, [])

    if !Enum.empty?(used_parent_aggregates) ||
         Ash.Actions.Read.Relationships.has_parent_expr?(
           relationship,
           query.__ash_bindings__[:context],
           query.__ash_bindings__[:domain]
         ) do
      join_many_to_many_with_parent_expr(
        query,
        relationship,
        path,
        kind,
        source,
        aggregates_by_path,
        sort?,
        apply_filter,
        used_parent_aggregates,
        destination_filter
      )
    else
      join_relationship =
        Ash.Resource.Info.relationship(relationship.source, relationship.join_relationship)

      join_path = path ++ [join_relationship.name]

      full_path = path ++ [relationship.name]

      initial_ash_bindings = query.__ash_bindings__

      binding_data = %{type: kind, path: full_path, source: source}

      used_aggregates = Map.get(aggregates_by_path, full_path, [])

      query =
        query
        |> AshSql.Bindings.add_binding(%{
          path: join_path,
          type: :left,
          source: source
        })
        |> AshSql.Bindings.add_binding(binding_data)

      with {:ok, query} <- maybe_join_parent_expr(query, destination_filter),
           {:ok, relationship_through} <- related_subquery(join_relationship, query),
           {:ok, relationship_destination} <-
             related_subquery(relationship, query,
               sort?: sort?,
               apply_filter?: apply_filter,
               refs_at_path: path
             ) do
        relationship_through = set_join_prefix(relationship_through, query, relationship.through)

        relationship_destination =
          set_join_prefix(relationship_destination, query, relationship.destination)

        {relationship_destination, dest_acc} =
          maybe_apply_filter(
            relationship_destination,
            query,
            query.__ash_bindings__,
            apply_filter
          )

        query =
          query
          |> AshSql.Bindings.merge_expr_accumulator(dest_acc)

        binding_kinds =
          case kind do
            :left ->
              [:left, :inner]

            :inner ->
              [:left, :inner]

            other ->
              [other]
          end

        current_binding =
          Enum.find_value(
            initial_ash_bindings.bindings,
            initial_ash_bindings.root_binding,
            fn {binding, data} ->
              if data.type in binding_kinds && data.path == path do
                binding
              end
            end
          )

        query =
          case kind do
            :inner ->
              from(_ in query,
                join: through in ^relationship_through,
                as: ^initial_ash_bindings.current,
                on:
                  field(as(^current_binding), ^relationship.source_attribute) ==
                    field(through, ^relationship.source_attribute_on_join_resource),
                join: destination in ^relationship_destination,
                as: ^(initial_ash_bindings.current + 1),
                on:
                  field(destination, ^relationship.destination_attribute) ==
                    field(through, ^relationship.destination_attribute_on_join_resource)
              )

            _ ->
              from(_ in query,
                left_join: through in ^relationship_through,
                as: ^initial_ash_bindings.current,
                on:
                  field(as(^current_binding), ^relationship.source_attribute) ==
                    field(through, ^relationship.source_attribute_on_join_resource),
                left_join: destination in ^relationship_destination,
                as: ^(initial_ash_bindings.current + 1),
                on:
                  field(destination, ^relationship.destination_attribute) ==
                    field(through, ^relationship.destination_attribute_on_join_resource)
              )
          end

        AshSql.Aggregate.add_aggregates(
          query,
          used_aggregates,
          relationship.destination,
          false,
          initial_ash_bindings.current + 1,
          {query.__ash_bindings__.resource, full_path}
        )
        |> with_join_binding(initial_ash_bindings.current + 1)
      end
    end
  end

  defp join_relationship(
         query,
         relationship,
         path,
         kind,
         source,
         aggregates_by_path,
         _sort?,
         apply_filter
       ) do
    full_path = path ++ [relationship.name]
    initial_ash_bindings = query.__ash_bindings__

    binding_data = %{type: kind, path: full_path, source: source}

    query = AshSql.Bindings.add_binding(query, binding_data)

    used_aggregates = Map.get(aggregates_by_path, full_path, [])

    binding_kinds =
      case kind do
        :left ->
          [:left, :inner]

        :inner ->
          [:left, :inner]

        other ->
          [other]
      end

    current_binding =
      Enum.find_value(
        initial_ash_bindings.bindings,
        initial_ash_bindings.root_binding,
        fn {binding, data} ->
          if data.type in binding_kinds && data.path == path do
            binding
          end
        end
      )

    destination_filter =
      relationship.destination
      |> Ash.Query.do_filter(relationship.filter, parent_stack: [query.__ash_bindings__.resource])
      |> Map.get(:filter)

    parent_expr = parent_expr(destination_filter)

    used_parent_aggregates = Ash.Filter.used_aggregates(parent_expr, [])
    require_lateral? = !Enum.empty?(used_parent_aggregates)

    with {:ok, query} <-
           maybe_join_parent_expr(query, destination_filter,
             path: relationship_path_to_relationships(query.__ash_bindings__.resource, path)
           ),
         {:ok, query} <-
           AshSql.Aggregate.add_aggregates(
             query,
             used_parent_aggregates,
             initial_ash_bindings.resource,
             false,
             current_binding
           ) do
      case related_subquery(relationship, query,
             # The join discards the subquery's ordering, so it only matters when
             # the subquery is limited to the first row(s) by that ordering.
             sort?:
               Map.get(relationship, :from_many?) ||
                 is_integer(Map.get(relationship, :limit)) ||
                 (Map.get(relationship, :offset) || 0) > 0,
             apply_filter: apply_filter,
             start_bindings_at: 500,
             refs_at_path: path,
             require_lateral?: require_lateral?,
             filter_subquery?: true,
             join_binding:
               if(!Map.get(relationship, :from_many?), do: initial_ash_bindings.current),
             on_subquery: fn subquery ->
               if !Map.get(relationship, :from_many?) || Map.get(relationship, :no_attributes?) do
                 subquery
               else
                 source_ref =
                   AshSql.Expr.ref_binding(
                     %Ref{
                       attribute:
                         Ash.Resource.Info.attribute(
                           query.__ash_bindings__.resource,
                           relationship.source_attribute
                         ),
                       resource: query.__ash_bindings__.resource,
                       relationship_path: path
                     },
                     query.__ash_bindings__
                   )

                 Ecto.Query.from(destination in subquery,
                   where:
                     field(parent_as(^source_ref), ^relationship.source_attribute) ==
                       field(destination, ^relationship.destination_attribute)
                 )
               end
             end,
             on_parent_expr: fn subquery ->
               if Map.get(relationship, :no_attributes?) do
                 subquery
               else
                 from(row in subquery,
                   where:
                     field(parent_as(^current_binding), ^relationship.source_attribute) ==
                       field(
                         row,
                         ^relationship.destination_attribute
                       )
                 )
               end
             end
           ) do
        {:error, error} ->
          {:error, error}

        {:ok, relationship_destination} ->
          query =
            case {kind, Map.get(relationship, :no_attributes?, false),
                  require_lateral? ||
                    relationship_destination.__ash_bindings__.context[:data_layer][
                      :has_parent_expr?
                    ] || Map.get(relationship, :from_many?, false)} do
              {:inner, true, false} ->
                from(_ in query,
                  join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )

              {:inner, true, true} ->
                from(_ in query,
                  inner_lateral_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )

              {:inner, false, false} ->
                from(_ in query,
                  join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on:
                    field(as(^current_binding), ^relationship.source_attribute) ==
                      field(
                        destination,
                        ^relationship.destination_attribute
                      )
                )

              {:inner, false, true} ->
                from(_ in query,
                  inner_lateral_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )

              {:left, true, false} ->
                from(_ in query,
                  left_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )

              {:left, true, true} ->
                from(_ in query,
                  left_lateral_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )

              {:left, false, false} ->
                from(_ in query,
                  left_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on:
                    field(as(^current_binding), ^relationship.source_attribute) ==
                      field(
                        destination,
                        ^relationship.destination_attribute
                      )
                )

              {:left, false, true} ->
                from(_ in query,
                  left_lateral_join: destination in ^relationship_destination,
                  as: ^initial_ash_bindings.current,
                  on: true
                )
            end

          AshSql.Aggregate.add_aggregates(
            query,
            used_aggregates,
            relationship.destination,
            false,
            initial_ash_bindings.current,
            {query.__ash_bindings__.resource, full_path}
          )
          |> with_join_binding(initial_ash_bindings.current)
      end
    end
  end

  defp join_many_to_many_with_parent_expr(
         query,
         relationship,
         path,
         kind,
         source,
         aggregates_by_path,
         sort?,
         apply_filter,
         used_parent_aggregates,
         destination_filter
       ) do
    join_relationship =
      Ash.Resource.Info.relationship(relationship.source, relationship.join_relationship)

    join_path = path ++ [join_relationship.name]

    full_path = path ++ [relationship.name]

    initial_ash_bindings = query.__ash_bindings__

    binding_data = %{type: kind, path: full_path, source: source}

    used_aggregates = Map.get(aggregates_by_path, full_path, [])

    binding_kinds =
      case kind do
        :left ->
          [:left, :inner]

        :inner ->
          [:left, :inner]

        other ->
          [other]
      end

    current_binding =
      Enum.find_value(
        initial_ash_bindings.bindings,
        initial_ash_bindings.root_binding,
        fn {binding, data} ->
          if data.type in binding_kinds && data.path == path do
            binding
          end
        end
      )

    query_with_bindings =
      AshSql.Bindings.add_binding(query, %{
        path: join_path,
        type: :left,
        source: source
      })

    query_with_bindings =
      put_in(
        query_with_bindings.__ash_bindings__[:lateral_join_bindings],
        query.__ash_bindings__.current
      )

    with {:ok, query} <-
           maybe_join_parent_expr(query, destination_filter,
             path: relationship_path_to_relationships(query.__ash_bindings__.resource, path)
           ),
         {:ok, query} <-
           AshSql.Aggregate.add_aggregates(
             query,
             used_parent_aggregates,
             initial_ash_bindings.resource,
             false,
             current_binding
           ),
         {:ok, relationship_through} <- related_subquery(join_relationship, query),
         {:ok, relationship_destination} <-
           related_subquery(relationship, query_with_bindings,
             sort?: sort?,
             apply_filter?: apply_filter,
             on_subquery: fn subquery ->
               case kind do
                 :inner ->
                   from(destination in subquery,
                     join: through in ^relationship_through,
                     as: ^initial_ash_bindings.current,
                     on:
                       field(through, ^relationship.destination_attribute_on_join_resource) ==
                         field(destination, ^relationship.destination_attribute),
                     on:
                       field(parent_as(^current_binding), ^relationship.source_attribute) ==
                         field(through, ^relationship.source_attribute_on_join_resource)
                   )

                 _ ->
                   from(destination in subquery,
                     left_join: through in ^relationship_through,
                     as: ^initial_ash_bindings.current,
                     on:
                       field(through, ^relationship.destination_attribute_on_join_resource) ==
                         field(destination, ^relationship.destination_attribute),
                     on:
                       field(parent_as(^current_binding), ^relationship.source_attribute) ==
                         field(through, ^relationship.source_attribute_on_join_resource)
                   )
               end
             end,
             refs_at_path: path
           ) do
      {relationship_destination, dest_acc} =
        maybe_apply_filter(
          relationship_destination,
          query,
          query.__ash_bindings__,
          apply_filter
        )

      query =
        query
        |> AshSql.Bindings.merge_expr_accumulator(dest_acc)

      query =
        case kind do
          :inner ->
            from(row in query,
              inner_lateral_join: destination in ^relationship_destination,
              on: true,
              as: ^initial_ash_bindings.current
            )

          :left ->
            from(row in query,
              left_lateral_join: destination in ^relationship_destination,
              on: true,
              as: ^initial_ash_bindings.current
            )
        end

      query =
        query
        |> AshSql.Bindings.add_binding(binding_data)

      AshSql.Aggregate.add_aggregates(
        query,
        used_aggregates,
        relationship.destination,
        false,
        initial_ash_bindings.current,
        {query.__ash_bindings__.resource, full_path}
      )
      |> with_join_binding(initial_ash_bindings.current)
    end
  end

  @doc false
  def maybe_apply_filter(query, _root_query, _bindings, nil),
    do: {query, %AshSql.Expr.ExprInfo{}}

  def maybe_apply_filter(query, root_query, bindings, filter) do
    {dynamic, acc} = AshSql.Expr.dynamic_expr(root_query, filter, bindings, true)
    {from(row in query, where: ^dynamic), acc}
  end

  defp get_read_action(%{read_action: nil} = rel) do
    Ash.Resource.Info.primary_action!(rel.destination, :read)
  end

  defp get_read_action(rel) do
    Ash.Resource.Info.action(rel.destination, rel.read_action)
  end
end
