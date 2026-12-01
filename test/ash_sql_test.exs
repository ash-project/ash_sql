# SPDX-FileCopyrightText: 2024 ash_sql contributors <https://github.com/ash-project/ash_sql/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule AshSqlTest do
  @moduledoc false
  use ExUnit.Case, async: true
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
    test "keeps the five-argument API" do
      assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource) == [prefix: "public"]
    end

    test "adds observability options alongside the tenant prefix and timeout" do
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

    test "preserves an explicit nil telemetry event" do
      context = %{data_layer: %{repo_opts: [telemetry_event: nil]}}

      assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource, context) ==
               [prefix: "public", telemetry_event: nil]
    end

    test "ignores an absent or nil repo_opts" do
      for context <- [%{}, %{data_layer: %{}}, %{data_layer: %{repo_opts: nil}}] do
        assert AshSql.repo_opts(nil, SqlImplementation, nil, nil, Resource, context) ==
                 [prefix: "public"]
      end
    end

    test "rejects unsupported keys, repeated keys, invalid values and non-keyword lists" do
      for opts <- [
            [prefix: "other"],
            [timeout: 1],
            [unknown: true],
            [telemetry_event: nil, telemetry_event: [:custom]],
            [telemetry_event: :custom],
            [telemetry_event: []],
            [telemetry_options: %{tag: :test}],
            [log: :loud],
            %{log: false},
            ["log"],
            [{"log", false}]
          ] do
        context = %{data_layer: %{repo_opts: opts}}

        error =
          assert_raise ArgumentError, ~r/^context\.data_layer\.repo_opts must be/, fn ->
            AshSql.repo_opts(nil, SqlImplementation, 250, "tenant", TenantResource, context)
          end

        refute Exception.message(error) =~ inspect(opts)
      end
    end
  end
end
