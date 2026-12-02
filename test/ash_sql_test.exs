# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSqlTest do
  @moduledoc false
  use ExUnit.Case
  doctest AshSql

  defmodule Resource do
    use Ash.Resource, domain: nil, validate_domain_inclusion?: false
  end

  defmodule TenantResource do
    use Ash.Resource, domain: nil, validate_domain_inclusion?: false

    multitenancy do
      strategy(:context)
    end
  end

  defmodule SqlImplementation do
    def schema(_resource), do: "public"
  end

  describe "repo_opts" do
    test "without a context returns only the prefix" do
      assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource) == [prefix: "public"]
    end

    test "merges context repo_opts with the tenant prefix and timeout" do
      context = %{
        data_layer: %{
          repo_opts: [
            telemetry_event: [:custom, :query],
            telemetry_options: [tag: :test],
            log: :info
          ]
        }
      }

      opts = AshSql.repo_opts(nil, SqlImplementation, 250, "tenant", TenantResource, context)

      assert Enum.sort(opts) ==
               Enum.sort(
                 timeout: 250,
                 prefix: "tenant",
                 telemetry_event: [:custom, :query],
                 telemetry_options: [tag: :test],
                 log: :info
               )
    end

    test "accepts nil and false, and any telemetry_options" do
      for repo_opts <- [
            [log: nil],
            [log: false],
            [telemetry_event: nil],
            [telemetry_event: false],
            [telemetry_options: [:custom_metadata]]
          ] do
        context = %{data_layer: %{repo_opts: repo_opts}}

        assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource, context) ==
                 [prefix: "public"] ++ repo_opts
      end
    end

    test "ignores a missing or nil repo_opts" do
      for context <- [%{}, %{data_layer: %{}}, %{data_layer: %{repo_opts: nil}}] do
        assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource, context) ==
                 [prefix: "public"]
      end
    end

    test "rejects other keys and invalid values" do
      for repo_opts <- [
            [prefix: "other"],
            [timeout: 1],
            [unknown: true],
            [log: :loud],
            [telemetry_event: :custom],
            [telemetry_event: []],
            [telemetry_event: ["custom"]],
            %{log: false},
            [:log],
            [{"log", false}]
          ] do
        context = %{data_layer: %{repo_opts: repo_opts}}

        assert_raise Spark.Options.ValidationError, fn ->
          AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource, context)
        end
      end
    end
  end
end
