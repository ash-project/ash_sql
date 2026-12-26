<!--
SPDX-FileCopyrightText: 2020 Zach Daniel

SPDX-License-Identifier: MIT
-->

# Change Log

All notable changes to this project will be documented in this file.
See [Conventional Commits](Https://conventionalcommits.org) for commit guidelines.

<!-- changelog -->

## [v0.9.3](https://github.com/ash-project/ash_sql/compare/v0.9.2...v0.9.3) (2026-12-26)




### Bug Fixes:

* start a related subquery's bindings after the enclosing query's (#299) by [@etareduction](https://github.com/etareduction) [(#299)](https://github.com/ash-project/ash_sql/pull/299)

* handle get_path with a nil source in expressions and sorts (#298) by sevenseacat [(#298)](https://github.com/ash-project/ash_sql/pull/298)

* apply a many_to_many's join filter to its destination, not its source (#297) by jeroen11dijk [(#297)](https://github.com/ash-project/ash_sql/pull/297)

* drop the subquery's join bindings from the outer query of a distinct wrapped in a join, so its sort joins the aggregates it needs instead of referencing missing bindings (#296) by Or1onEXE [(#296)](https://github.com/ash-project/ash_sql/pull/296)

## [v0.9.2](https://github.com/ash-project/ash_sql/compare/v0.9.1...v0.9.2) (2026-12-04)




### Bug Fixes:

* hydrate calculation sort refs when adding distinct for to-many joins by [@zachdaniel](https://github.com/zachdaniel)

* translate start_of_day/2 for time zone expressions, timestamps and dates (#293) by agustin2606 [(#293)](https://github.com/ash-project/ash_sql/pull/293)

## [v0.9.1](https://github.com/ash-project/ash_sql/compare/v0.9.0...v0.9.1) (2026-12-04)




### Bug Fixes:

* [security] read an aggregate that was given a tenant in that tenant ([CVE-2026-128360](https://cna.erlef.org/cves/CVE-2026-128360.html), [GHSA-3496-vm79-25q9](https://github.com/ash-project/ash_sql/security/advisories/GHSA-3496-vm79-25q9)) by Paul Schoenfelder

## [v0.9.0](https://github.com/ash-project/ash_sql/compare/v0.8.9...v0.9.0) (2026-12-03)




### Features:

* accept per-query repo options in data layer context (#290) by palermo-git

### Bug Fixes:

* apply query offset and sort to query-level aggregates by [@zachdaniel](https://github.com/zachdaniel)

* select optimized `first` aggregates through their load (#288) by James Harton

## [v0.8.9](https://github.com/ash-project/ash_sql/compare/v0.8.8...v0.8.9) (2026-11-16)




### Improvements:

* bottom up type determination by [@zachdaniel](https://github.com/zachdaniel)

### Bug Fixes:

* keep flattened calculations when wrapping a distinct query for aggregates (#284) by nat-e [(#284)](https://github.com/ash-project/ash_sql/pull/284)

## [v0.8.8](https://github.com/ash-project/ash_sql/compare/v0.8.7...v0.8.8) (2026-11-05)




### Bug Fixes:

* detect `parent/1` in aggregate filters with `Ash.Filter.has_parent_expr?/1` by [@zachdaniel](https://github.com/zachdaniel)

* extract sort outside of subquery for aggregate loading by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.7](https://github.com/ash-project/ash_sql/compare/v0.8.6...v0.8.7) (2026-11-04)




### Bug Fixes:

* don't use join table to determine if subquery is needed by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.6](https://github.com/ash-project/ash_sql/compare/v0.8.5...v0.8.6) (2026-11-04)




### Bug Fixes:

* prevent ecto query planning bug by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.5](https://github.com/ash-project/ash_sql/compare/v0.8.4...v0.8.5) (2026-11-02)




### Improvements:

* only calculate per-path aggregates once while joining by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.4](https://github.com/ash-project/ash_sql/compare/v0.8.3...v0.8.4) (2026-10-25)




### Bug Fixes:

* order uniq list aggregates by their cast field by [@zachdaniel](https://github.com/zachdaniel)

* add aggregates referenced by calcs used as aggregate fields by [@zachdaniel](https://github.com/zachdaniel)

* properly select bindings for distinct queries by [@zachdaniel](https://github.com/zachdaniel)

* ensure tenant properly scopes all aggregate values by [@zachdaniel](https://github.com/zachdaniel)

* don't apply filter unnecessarily on resource aggregates by [@zachdaniel](https://github.com/zachdaniel)

* ensure that multitenancy bypass is honored in aggregates by [@zachdaniel](https://github.com/zachdaniel)

* properly join many to many for parent references to work by [@zachdaniel](https://github.com/zachdaniel)

* ensure that aggregate fields are joined by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.3](https://github.com/ash-project/ash_sql/compare/v0.8.2...v0.8.3) (2026-10-18)




### Bug Fixes:

* various issues w/ aggregate naming and type fetching by [@zachdaniel](https://github.com/zachdaniel)

* compile parent(rel.id) or-filters as EXISTS instead of joining b… (#265) by TravelCurry02 [(#265)](https://github.com/ash-project/ash_sql/pull/265)

* add prefix to aggregate queries (#272) by arstamm [(#272)](https://github.com/ash-project/ash_sql/pull/272)

## [v0.8.2](https://github.com/ash-project/ash_sql/compare/v0.8.1...v0.8.2) (2026-10-13)




### Bug Fixes:

* flatten nested calculation and aggregate select merge bases (#270) by [@barnabasJ](https://github.com/barnabasJ) [(#270)](https://github.com/ash-project/ash_sql/pull/270)

* resolve optimized first aggregates from their exact authorized joins (#269) by [@barnabasJ](https://github.com/barnabasJ) [(#269)](https://github.com/ash-project/ash_sql/pull/269)

* retain authorized bindings for optimized aggregate references by [@barnabasJ](https://github.com/barnabasJ) [(#269)](https://github.com/ash-project/ash_sql/pull/269)

* retain direct ordering for compatible distinct pagination (#268) by Alt-iOS [(#268)](https://github.com/ash-project/ash_sql/pull/268)

## [v0.8.1](https://github.com/ash-project/ash_sql/compare/v0.8.0...v0.8.1) (2026-10-05)




### Bug Fixes:

* handle list aggregates sorted on other fields by [@zachdaniel](https://github.com/zachdaniel)

* properly handle `false` default values in aggregates by [@zachdaniel](https://github.com/zachdaniel)

## [v0.8.0](https://github.com/ash-project/ash_sql/compare/v0.7.6...v0.8.0) (2026-10-03)




### Features:

* add temporal features by [@zachdaniel](https://github.com/zachdaniel)

### Improvements:

* add a Grouped strategy for aggregates (#264) by Will Townsend [(#264)](https://github.com/ash-project/ash_sql/pull/264)

### Bug Fixes:

* sort from_many? relationships in aggregate joins (#266) by Daniel Gollings [(#266)](https://github.com/ash-project/ash_sql/pull/266)

## [v0.7.6](https://github.com/ash-project/ash_sql/compare/v0.7.5...v0.7.6) (2026-09-18)




### Improvements:

* optimize limited aggregates by [@zachdaniel](https://github.com/zachdaniel)

## [v0.7.5](https://github.com/ash-project/ash_sql/compare/v0.7.4...v0.7.5) (2026-09-15)




### Bug Fixes:

* fix aggregate field determination by [@zachdaniel](https://github.com/zachdaniel)

## [v0.7.4](https://github.com/ash-project/ash_sql/compare/v0.7.3...v0.7.4) (2026-09-15)




### Bug Fixes:

* count codepoints on the stored value, not a normalized copy (#261) by [@matt-beanland](https://github.com/matt-beanland) [(#261)](https://github.com/ash-project/ash_sql/pull/261)

## [v0.7.3](https://github.com/ash-project/ash_sql/compare/v0.7.2...v0.7.3) (2026-09-06)




### Bug Fixes:

* handle nested filters in exists rewrite by [@zachdaniel](https://github.com/zachdaniel)

## [v0.7.2](https://github.com/ash-project/ash_sql/compare/v0.7.1...v0.7.2) (2026-09-05)




### Bug Fixes:

* don't drop the tail of a multi-hop exists path with an unanchored predicate (#259) by [@barnabasJ](https://github.com/barnabasJ) [(#259)](https://github.com/ash-project/ash_sql/pull/259)

### Improvements:

* support new string length functions by [@zachdaniel](https://github.com/zachdaniel)

## [v0.7.1](https://github.com/ash-project/ash_sql/compare/v0.7.0...v0.7.1) (2026-08-30)




### Bug Fixes:

* trim all whitespace in string_trim, not only literal spaces (CVE-2026-80227) by [@zachdaniel](https://github.com/zachdaniel)

* escape backslashes in contains/starts_with/ends_with to prevent LIKE injection (CVE-2026-78691) by [@zachdaniel](https://github.com/zachdaniel)

* keep the tenant schema prefix when aggregating over a distinct query (CVE-2026-81318) by [@zachdaniel](https://github.com/zachdaniel)

* distinguish same-named aggregates that differ only by filter (CVE-2026-81316) by [@zachdaniel](https://github.com/zachdaniel)

* apply exists/2 predicate when a limited relationship has a parent() filter (CVE-2026-77454) by [@zachdaniel](https://github.com/zachdaniel)

* be extra careful in case someone does something stupid with get_path fields by [@zachdaniel](https://github.com/zachdaniel)

* use official expression generator for calculation hydration by [@zachdaniel](https://github.com/zachdaniel)

* the length of an empty array is zero by [@zachdaniel](https://github.com/zachdaniel) [(#255)](https://github.com/ash-project/ash_sql/pull/255)

* honour a fields constraint when extracting a map field by [@zachdaniel](https://github.com/zachdaniel) [(#254)](https://github.com/ash-project/ash_sql/pull/254)

* string_position is zero based, and nil when the substring is absent by [@zachdaniel](https://github.com/zachdaniel) [(#253)](https://github.com/ash-project/ash_sql/pull/253)

* round with no precision and round over float by [@zachdaniel](https://github.com/zachdaniel) [(#252)](https://github.com/ash-project/ash_sql/pull/252)

* the length of an empty array is zero by [@matt-beanland](https://github.com/matt-beanland) [(#255)](https://github.com/ash-project/ash_sql/pull/255)

* honour a fields constraint when extracting a map field by [@matt-beanland](https://github.com/matt-beanland) [(#254)](https://github.com/ash-project/ash_sql/pull/254)

* string_position is zero based, and nil when the substring is absent by [@matt-beanland](https://github.com/matt-beanland) [(#253)](https://github.com/ash-project/ash_sql/pull/253)

* round to no decimal places by default, over numeric so round/2 resolves by [@matt-beanland](https://github.com/matt-beanland) [(#252)](https://github.com/ash-project/ash_sql/pull/252)

## [v0.7.0](https://github.com/ash-project/ash_sql/compare/v0.6.9...v0.7.0) (2026-08-20)




### Features:

* render the range expressions to their Postgres operators by [@zachdaniel](https://github.com/zachdaniel) [(#248)](https://github.com/ash-project/ash_sql/pull/248)

* render the range expressions to their Postgres operators by [@matt-beanland](https://github.com/matt-beanland) [(#248)](https://github.com/ash-project/ash_sql/pull/248)

### Bug Fixes:

* pass actor to Ash.Query.for_read for aggregate and sort by [@zachdaniel](https://github.com/zachdaniel) [(#250)](https://github.com/ash-project/ash_sql/pull/250)

* respect opts[:left_only?] argument passed to join_all_relationships by [@zachdaniel](https://github.com/zachdaniel) [(#249)](https://github.com/ash-project/ash_sql/pull/249)

* pass actor to Ash.Query.for_read for aggregate and sort by Jonas Cosandey [(#250)](https://github.com/ash-project/ash_sql/pull/250)

* respect opts[:left_only?] argument passed to join_all_relationships by Jonas Cosandey [(#249)](https://github.com/ash-project/ash_sql/pull/249)

## [v0.6.9](https://github.com/ash-project/ash_sql/compare/v0.6.8...v0.6.9) (2026-08-16)




### Improvements:

* add Implementation.list_expr/6 so adapters can render list literals by [@zachdaniel](https://github.com/zachdaniel) [(#247)](https://github.com/ash-project/ash_sql/pull/247)

## [v0.6.8](https://github.com/ash-project/ash_sql/compare/v0.6.7...v0.6.8) (2026-08-14)




### Improvements:

* support a cast mechanism when casting refs by [@zachdaniel](https://github.com/zachdaniel)

* support the Duration form of ago, from_now, datetime_addâ¦ by [@zachdaniel](https://github.com/zachdaniel) [(#245)](https://github.com/ash-project/ash_sql/pull/245)

* support the Duration form of ago, from_now, datetime_add and date_add by [@matt-beanland](https://github.com/matt-beanland) [(#245)](https://github.com/ash-project/ash_sql/pull/245)

## [v0.6.7](https://github.com/ash-project/ash_sql/compare/v0.6.6...v0.6.7) (2026-08-11)




### Bug Fixes:

* fix aggregate references inside of unions by [@zachdaniel](https://github.com/zachdaniel)

* apply each combination part to the whole of what precedes it by [@matt-beanland](https://github.com/matt-beanland) [(#244)](https://github.com/ash-project/ash_sql/pull/244)

## [v0.6.6](https://github.com/ash-project/ash_sql/compare/v0.6.5...v0.6.6) (2026-07-22)




### Bug Fixes:

* ensure limits/offsets are applied in all aggregates by [@zachdaniel](https://github.com/zachdaniel)

* use aggregate read_action instead of using default relationship read (#239) by averypeck [(#239)](https://github.com/ash-project/ash_sql/pull/239)

* preserve shared context in lateral join source queries (#238) by [@nallwhy](https://github.com/nallwhy) [(#238)](https://github.com/ash-project/ash_sql/pull/238)

### Improvements:

* Use relationship read action arguments in joins (#237) by [@jechol](https://github.com/jechol) [(#237)](https://github.com/ash-project/ash_sql/pull/237)

## [v0.6.5](https://github.com/ash-project/ash_sql/compare/v0.6.4...v0.6.5) (2026-06-20)




### Bug Fixes:

* use tenant from root query when setting lateral join prefix by [@zachdaniel](https://github.com/zachdaniel)

* use mutate repo for queries with locks (#234) by Jesse Williams [(#234)](https://github.com/ash-project/ash_sql/pull/234)

## [v0.6.4](https://github.com/ash-project/ash_sql/compare/v0.6.3...v0.6.4) (2026-05-28)




### Bug Fixes:

* properly cast calculations in all sub-expressions by [@zachdaniel](https://github.com/zachdaniel)

## [v0.6.3](https://github.com/ash-project/ash_sql/compare/v0.6.2...v0.6.3) (2026-05-03)




### Improvements:

* support starts/ends_with by [@zachdaniel](https://github.com/zachdaniel)

## [v0.6.2](https://github.com/ash-project/ash_sql/compare/v0.6.1...v0.6.2) (2026-05-01)




### Bug Fixes:

* ensure aggregates are threaded through already joined paths by Zach Daniel

* use `date_add` instead of `datetime_add` when adding dates by Zach Daniel

* don't wrap in subquery if in a lateral join by Zach Daniel

## [v0.6.1](https://github.com/ash-project/ash_sql/compare/v0.6.0...v0.6.1) (2026-04-13)




### Bug Fixes:

* use binding instead of 0 in add_aggregates (#226) by StephanH90 [(#226)](https://github.com/ash-project/ash_sql/pull/226)

## [v0.6.0](https://github.com/ash-project/ash_sql/compare/v0.5.5...v0.6.0) (2026-04-12)




### Features:

* support relationship through (#212) by Kenneth Kostrešević [(#212)](https://github.com/ash-project/ash_sql/pull/212)

## [v0.5.5](https://github.com/ash-project/ash_sql/compare/v0.5.4...v0.5.5) (2026-04-01)




### Bug Fixes:

* ensure IsDistinctFrom and IsNotDistinctFrom have their arguments typed by [@zachdaniel](https://github.com/zachdaniel)

## [v0.5.4](https://github.com/ash-project/ash_sql/compare/v0.5.3...v0.5.4) (2026-03-31)




### Bug Fixes:

* properly type cast inpust to intersects function by [@zachdaniel](https://github.com/zachdaniel)

## [v0.5.3](https://github.com/ash-project/ash_sql/compare/v0.5.2...v0.5.3) (2026-03-27)




### Bug Fixes:

* only set sub_expr for literal values by [@zachdaniel](https://github.com/zachdaniel)

## [v0.5.2](https://github.com/ash-project/ash_sql/compare/v0.5.1...v0.5.2) (2026-03-27)




### Bug Fixes:

* properly avoid type casts on maps w/ fields by [@zachdaniel](https://github.com/zachdaniel)

## [v0.5.1](https://github.com/ash-project/ash_sql/compare/v0.5.0...v0.5.1) (2026-03-22)




### Bug Fixes:

* don't include the data layer in the context of subqueries by [@zachdaniel](https://github.com/zachdaniel)

## [v0.5.0](https://github.com/ash-project/ash_sql/compare/v0.4.5...v0.5.0) (2026-03-05)




### Features:

* support offset option in relationship joins (#214) by [@nallwhy](https://github.com/nallwhy) [(#214)](https://github.com/ash-project/ash_sql/pull/214)

### Bug Fixes:

* special case keyword list values in set statements by [@zachdaniel](https://github.com/zachdaniel)

* select name from first_relationship struct (#218) by Philip Capel [(#218)](https://github.com/ash-project/ash_sql/pull/218)

* Fix CaseClauseError when filtering/sorting on doubly-nested embedded resource fields (#217) by sevenseacat [(#217)](https://github.com/ash-project/ash_sql/pull/217)

### Improvements:

* don't cast integer/string equality check unnecessarily by [@zachdaniel](https://github.com/zachdaniel)

## [v0.4.5](https://github.com/ash-project/ash_sql/compare/v0.4.4...v0.4.5) (2026-02-11)




### Improvements:

* do manual rel subquery regardless of no_attributes for aggregates (#213) by zackattackz [(#213)](https://github.com/ash-project/ash_sql/pull/213)

## [v0.4.4](https://github.com/ash-project/ash_sql/compare/v0.4.3...v0.4.4) (2026-02-05)




### Bug Fixes:

* use `array_agg` instead of `any_value` when `include_nil?` is true (#210) by sevenseacat [(#210)](https://github.com/ash-project/ash_sql/pull/210)

## [v0.4.3](https://github.com/ash-project/ash_sql/compare/v0.4.2...v0.4.3) (2026-02-03)




### Improvements:

* support atomics as insert values via subqueries by [@zachdaniel](https://github.com/zachdaniel)

## [v0.4.2](https://github.com/ash-project/ash_sql/compare/v0.4.1...v0.4.2) (2026-01-29)




### Bug Fixes:

* properly increment aggregate bindings across joins by [@zachdaniel](https://github.com/zachdaniel)

## [v0.4.1](https://github.com/ash-project/ash_sql/compare/v0.4.0...v0.4.1) (2026-01-29)




### Bug Fixes:

* `has_many` with `limit` and `sort` not respected in `exists` query filters (#198) by sevenseacat [(#198)](https://github.com/ash-project/ash_sql/pull/198)

* issues with multitenancy bypass in related queries (#205) by danielatdpg [(#205)](https://github.com/ash-project/ash_sql/pull/205)

## [v0.4.0](https://github.com/ash-project/ash_sql/compare/v0.3.16...v0.4.0) (2026-01-29)




### Features:

* add support for is_distinct_from and is_not_distinct_from functions (#200) by [@jechol](https://github.com/jechol) [(#200)](https://github.com/ash-project/ash_sql/pull/200)

* add SQL generation for is_distinct_from operators by [@jechol](https://github.com/jechol) [(#200)](https://github.com/ash-project/ash_sql/pull/200)

* add support for is_distinct_from and is_not_distinct_from functions by [@jechol](https://github.com/jechol) [(#200)](https://github.com/ash-project/ash_sql/pull/200)

### Bug Fixes:

* flatten nested calculation/aggregate maps before wrapping in subquery for aggregates (#206) by sevenseacat [(#206)](https://github.com/ash-project/ash_sql/pull/206)

## [v0.3.16](https://github.com/ash-project/ash_sql/compare/v0.3.15...v0.3.16) (2025-12-24)




### Bug Fixes:

* don't select `:calculations` in subquery if its been merged by [@zachdaniel](https://github.com/zachdaniel)

* expand aggregate expressions for ref finding by [@zachdaniel](https://github.com/zachdaniel)

* aggregate with parent ref in relationship filter and sorting on relationship field (#197) by Alan Heywood [(#197)](https://github.com/ash-project/ash_sql/pull/197)

* binding error when loading aggregate (#196) by Alan Heywood [(#196)](https://github.com/ash-project/ash_sql/pull/196)

## [v0.3.15](https://github.com/ash-project/ash_sql/compare/v0.3.14...v0.3.15) (2025-11-28)




### Bug Fixes:

* ensure that filtered aggregates are selected in queries by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.14](https://github.com/ash-project/ash_sql/compare/v0.3.13...v0.3.14) (2025-11-23)




### Bug Fixes:

* ensure calculations are selected on aggregate subqueries by [@zachdaniel](https://github.com/zachdaniel)

* respect read action sort if relationship does not specify one (#194) by [@barnabasJ](https://github.com/barnabasJ) [(#194)](https://github.com/ash-project/ash_sql/pull/194)

* only merge already-computed aggregates when select? is true (#193) by Alan Heywood [(#193)](https://github.com/ash-project/ash_sql/pull/193)

* extract_fields_from_expr returns [] instead of all_attribute_names when a query selects all fields ({:&, [], [ix]}) but has no take clause (#192) by Daniel Gollings [(#192)](https://github.com/ash-project/ash_sql/pull/192)

## [v0.3.13](https://github.com/ash-project/ash_sql/compare/v0.3.12...v0.3.13) (2025-11-16)




### Bug Fixes:

* correctly extract fields when `take` is present in aggregate by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.12](https://github.com/ash-project/ash_sql/compare/v0.3.11...v0.3.12) (2025-11-09)




### Bug Fixes:

* preserve selected fields when wrapping in subquery for aggregates by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.11](https://github.com/ash-project/ash_sql/compare/v0.3.10...v0.3.11) (2025-11-05)




### Bug Fixes:

* properly type-cast NULL values in dynamic SQL expressions (#185) by [@Torkan](https://github.com/Torkan)

## [v0.3.10](https://github.com/ash-project/ash_sql/compare/v0.3.9...v0.3.10) (2025-10-29)




### Bug Fixes:

* properly type-cast NULL values in dynamic SQL expressions (#185) by [@Torkan](https://github.com/Torkan) [(#185)](https://github.com/ash-project/ash_sql/pull/185)

## [v0.3.9](https://github.com/ash-project/ash_sql/compare/v0.3.8...v0.3.9) (2025-10-19)




### Bug Fixes:

* more handling of storage types for typed struct arrays in AshSql by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.8](https://github.com/ash-project/ash_sql/compare/v0.3.7...v0.3.8) (2025-10-19)




### Bug Fixes:

* handle typed struct arrays with storage type :jsonb correctly (#183) by [@Torkan](https://github.com/Torkan) [(#183)](https://github.com/ash-project/ash_sql/pull/183)

* properly handle composition of nested calculation exists by [@zachdaniel](https://github.com/zachdaniel)

* ensure aggregate default values are always applied by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.7](https://github.com/ash-project/ash_sql/compare/v0.3.6...v0.3.7) (2025-10-15)




### Improvements:

* update Ash to 3.7 and fix deprecated calls by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.6](https://github.com/ash-project/ash_sql/compare/v0.3.5...v0.3.6) (2025-10-15)




### Improvements:

* support combination_acc/1 function to get current combination accumulator by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.5](https://github.com/ash-project/ash_sql/compare/v0.3.4...v0.3.5) (2025-10-15)




### Bug Fixes:

* ensure aggregates are unique by name before adding by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.4](https://github.com/ash-project/ash_sql/compare/v0.3.3...v0.3.4) (2025-10-14)




### Bug Fixes:

* properly avoid adding already computed aggregates by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.3](https://github.com/ash-project/ash_sql/compare/v0.3.2...v0.3.3) (2025-10-14)




### Improvements:

* support massive aggregate optimization by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.2](https://github.com/ash-project/ash_sql/compare/v0.3.1...v0.3.2) (2025-10-10)




### Bug Fixes:

* only do untyped expressions for array get_path types by [@zachdaniel](https://github.com/zachdaniel)

## [v0.3.1](https://github.com/ash-project/ash_sql/compare/v0.3.0...v0.3.1) (2025-10-10)




### Bug Fixes:

* weird typing issue with Postgres. (#178) by James Harton [(#178)](https://github.com/ash-project/ash_sql/pull/178)

### Improvements:

* Support calling immutable version of `ash_raise_error` (#175) by [@stevebrambilla](https://github.com/stevebrambilla) [(#175)](https://github.com/ash-project/ash_sql/pull/175)

* add immutable_errors? to sql behaviour by [@stevebrambilla](https://github.com/stevebrambilla) [(#175)](https://github.com/ash-project/ash_sql/pull/175)

## [v0.3.0](https://github.com/ash-project/ash_sql/compare/v0.2.93...v0.3.0) (2025-09-29)




### Features:

* implemented the SQL translation for Has/Intersects functions (#176) by Abdessabour Moutik [(#176)](https://github.com/ash-project/ash_sql/pull/176)

### Bug Fixes:

* don't add unnecessary option to `relationship_paths` by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.93](https://github.com/ash-project/ash_sql/compare/v0.2.92...v0.2.93) (2025-09-19)




### Bug Fixes:

* include all aggregates in joined query by [@zachdaniel](https://github.com/zachdaniel)

* handle arrays from get_path calls by [@zachdaniel](https://github.com/zachdaniel)

* use `?` operator for `in` in jsonb extract case by [@zachdaniel](https://github.com/zachdaniel)

* match on 4-tuple case for composite types by [@zachdaniel](https://github.com/zachdaniel)

* properly add parent referenced aggregates while joining by [@zachdaniel](https://github.com/zachdaniel)

* properly avoid duplicate distincts applied to queries by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.92](https://github.com/ash-project/ash_sql/compare/v0.2.91...v0.2.92) (2025-09-01)




### Bug Fixes:

* retain joined relationships for distinct requirements by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.91](https://github.com/ash-project/ash_sql/compare/v0.2.90...v0.2.91) (2025-08-31)




### Bug Fixes:

* handle case where sort is not set in bindings by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.90](https://github.com/ash-project/ash_sql/compare/v0.2.89...v0.2.90) (2025-08-21)




### Bug Fixes:

* Sanitize distinct in joins (#168) by [@jechol](https://github.com/jechol)

* don't distinct aggregate subqueries by [@zachdaniel](https://github.com/zachdaniel)

* Expand distinct with sort order (#162) by Kenneth Kostrešević

### Improvements:

* support unrelated aggregates (#164) by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.89](https://github.com/ash-project/ash_sql/compare/v0.2.88...v0.2.89) (2025-07-25)




### Bug Fixes:

* pull tenant from query properly by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.88](https://github.com/ash-project/ash_sql/compare/v0.2.87...v0.2.88) (2025-07-23)




### Bug Fixes:

* add missing pattern match on exists aggregate by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.87](https://github.com/ash-project/ash_sql/compare/v0.2.86...v0.2.87) (2025-07-22)




### Bug Fixes:

* include references within `exists` while building calculation joins by [@zachdaniel](https://github.com/zachdaniel)

* make it clear that we don't support aggregates w/ modify_query by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.86](https://github.com/ash-project/ash_sql/compare/v0.2.85...v0.2.86) (2025-07-17)




### Bug Fixes:

* ensure aggregates set `refs_at_path` and calc hydration uses them by [@zachdaniel](https://github.com/zachdaniel)

* ensure that decimal-producing calculations cast args as decimals by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.85](https://github.com/ash-project/ash_sql/compare/v0.2.84...v0.2.85) (2025-07-09)




### Bug Fixes:

* ensure we join nested parent references properly by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.84](https://github.com/ash-project/ash_sql/compare/v0.2.83...v0.2.84) (2025-07-02)




### Bug Fixes:

* handle parent paths in first relationship of exists path by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.83](https://github.com/ash-project/ash_sql/compare/v0.2.82...v0.2.83) (2025-06-25)




### Bug Fixes:

* ensure calculations are properly type cast by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.82](https://github.com/ash-project/ash_sql/compare/v0.2.81...v0.2.82) (2025-06-18)




### Improvements:

* optimize/simplify boolean functions like && and || by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.81](https://github.com/ash-project/ash_sql/compare/v0.2.80...v0.2.81) (2025-06-17)




### Improvements:

* fix another double-type-casting issue by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.80](https://github.com/ash-project/ash_sql/compare/v0.2.79...v0.2.80) (2025-06-12)




### Bug Fixes:

* don't double cast literals by [@zachdaniel](https://github.com/zachdaniel)

## [v0.2.79](https://github.com/ash-project/ash_sql/compare/v0.2.78...v0.2.79) (2025-06-10)




### Bug Fixes:

* ensure that subqueries have prefix set on atomic update selection by [@zachdaniel](https://github.com/zachdaniel)

* apply subquery schema on many-to-many relationships (#143) by kernel-io

## [v0.2.78](https://github.com/ash-project/ash_sql/compare/v0.2.77...v0.2.78) (2025-06-05)




### Bug Fixes:

* always cast operator types, even simple ones

* undo change that prevents casting literals

## [v0.2.77](https://github.com/ash-project/ash_sql/compare/v0.2.76...v0.2.77) (2025-06-04)




### Bug Fixes:

* clean up a whole slew of ecto hacks that arent necessary

* don't implicitly cast all values

### Improvements:

* reduce cases of double-typecasting

## [v0.2.76](https://github.com/ash-project/ash_sql/compare/v0.2.75...v0.2.76) (2025-05-23)




### Bug Fixes:

* retain constraints when type casting

## [v0.2.75](https://github.com/ash-project/ash_sql/compare/v0.2.74...v0.2.75) (2025-05-06)




### Bug Fixes:

* use higher start bindings to avoid shadowing (#133)

* fix calculation remapping post-distinct

### Improvements:

* support combination queries (#131)

* support combination queries

* Support rem through fragment (#130)

## [v0.2.74](https://github.com/ash-project/ash_sql/compare/v0.2.73...v0.2.74) (2025-05-01)




### Bug Fixes:

* don't group aggregates w/ parent refs

## [v0.2.73](https://github.com/ash-project/ash_sql/compare/v0.2.72...v0.2.73) (2025-04-29)




### Bug Fixes:

* prefix subqueries for atomic validations

* change start_of_day

## [v0.2.72](https://github.com/ash-project/ash_sql/compare/v0.2.71...v0.2.72) (2025-04-22)




### Bug Fixes:

* prefix subqueries for atomic validations

* change start_of_day

## [v0.2.71](https://github.com/ash-project/ash_sql/compare/v0.2.70...v0.2.71) (2025-04-17)




### Bug Fixes:

* convert tz properly for start_of_day

## [v0.2.70](https://github.com/ash-project/ash_sql/compare/v0.2.69...v0.2.70) (2025-04-17)




### Bug Fixes:

* handle query aggregate in aggregate field properly

## [v0.2.69](https://github.com/ash-project/ash_sql/compare/v0.2.68...v0.2.69) (2025-04-15)




### Bug Fixes:

* pass correct operation to split_statements (#121)

## [v0.2.68](https://github.com/ash-project/ash_sql/compare/v0.2.67...v0.2.68) (2025-04-15)




### Bug Fixes:

* duplicate aggregate pruning was pruning non-duplicates

* handle map type logic natively in ash_sql instead of extensions

## [v0.2.67](https://github.com/ash-project/ash_sql/compare/v0.2.66...v0.2.67) (2025-04-09)




### Bug Fixes:

* we do need to set the binding, but can just give it a unique name

* remove explicitly set binding.

## [v0.2.66](https://github.com/ash-project/ash_sql/compare/v0.2.65...v0.2.66) (2025-03-26)




### Bug Fixes:

* set proper `refs_at_path` for `exists` queries

## [v0.2.65](https://github.com/ash-project/ash_sql/compare/v0.2.64...v0.2.65) (2025-03-26)




### Bug Fixes:

* call `.to_tenant` on the ash query, not the ecto query

## [v0.2.64](https://github.com/ash-project/ash_sql/compare/v0.2.63...v0.2.64) (2025-03-26)




### Improvements:

* use new fill_template fn (#115)

## [v0.2.63](https://github.com/ash-project/ash_sql/compare/v0.2.62...v0.2.63) (2025-03-25)




### Bug Fixes:

* handle embeds typed as json/jsonb/map

## [v0.2.62](https://github.com/ash-project/ash_sql/compare/v0.2.61...v0.2.62) (2025-03-18)




### Bug Fixes:

* support aggregate queries that are against aggregates or calcs

* add handling for multidimensional arrays in `IN` operator

## [v0.2.61](https://github.com/ash-project/ash_sql/compare/v0.2.60...v0.2.61) (2025-03-11)




### Bug Fixes:

* don't use embedded resources as expressions

* hydrate aggregate expressions at the target

## [v0.2.60](https://github.com/ash-project/ash_sql/compare/v0.2.59...v0.2.60) (2025-03-03)




### Bug Fixes:

* properly join to parent paths in aggregate filters

## [v0.2.59](https://github.com/ash-project/ash_sql/compare/v0.2.58...v0.2.59) (2025-02-27)




### Bug Fixes:

* wrap strpos comparison in parenthesis

## [v0.2.58](https://github.com/ash-project/ash_sql/compare/v0.2.57...v0.2.58) (2025-02-25)




### Bug Fixes:

* various binding index fixes

* use new functions in `ash` for proper expansion

* use `count()` when no field is provided for count aggregate

## [v0.2.57](https://github.com/ash-project/ash_sql/compare/v0.2.56...v0.2.57) (2025-02-17)




### Bug Fixes:

* rewrite loaded calculations in distinct subqueries

* ensure literal maps are casted to maps in atomic update select

* cast complex types in operator signatures

## [v0.2.56](https://github.com/ash-project/ash_sql/compare/v0.2.55...v0.2.56) (2025-02-11)




### Bug Fixes:

* more consistent tz handling in `start_of_day`

## [v0.2.55](https://github.com/ash-project/ash_sql/compare/v0.2.54...v0.2.55) (2025-02-11)




### Improvements:

* add StringPosition expression (#98) (#99)

## [v0.2.54](https://github.com/ash-project/ash_sql/compare/v0.2.53...v0.2.54) (2025-02-08)




### Bug Fixes:

* properly join to aggregates in `parent` exprs in relationships

* handle non-utc timezoned databases

* join requirements in parent exprs in first relationship of aggregates

## [v0.2.53](https://github.com/ash-project/ash_sql/compare/v0.2.52...v0.2.53) (2025-02-05)




### Bug Fixes:

* simplify lateral join source

## [v0.2.52](https://github.com/ash-project/ash_sql/compare/v0.2.51...v0.2.52) (2025-02-04)




### Bug Fixes:

* ensure single agg query has bindings

## [v0.2.51](https://github.com/ash-project/ash_sql/compare/v0.2.50...v0.2.51) (2025-02-03)




### Bug Fixes:

* don't attempt to cast to `nil`

* Use modified query instead of original when calling add_single_aggs (#94)

## [v0.2.50](https://github.com/ash-project/ash_sql/compare/v0.2.49...v0.2.50) (2025-01-31)




### Bug Fixes:

* properly handle database time zones in `start_of_day/1-2`

## [v0.2.49](https://github.com/ash-project/ash_sql/compare/v0.2.48...v0.2.49) (2025-01-30)




### Improvements:

* support `start_of_day/1-2`

## [v0.2.48](https://github.com/ash-project/ash_sql/compare/v0.2.47...v0.2.48) (2025-01-23)




### Bug Fixes:

* handle nested many to many binding overlaps

## [v0.2.47](https://github.com/ash-project/ash_sql/compare/v0.2.46...v0.2.47) (2025-01-22)




### Bug Fixes:

* properly fetch source query for many to many rels

## [v0.2.46](https://github.com/ash-project/ash_sql/compare/v0.2.45...v0.2.46) (2025-01-20)




### Improvements:

* support `no_cast?` in bindings while expr parsing

## [v0.2.45](https://github.com/ash-project/ash_sql/compare/v0.2.44...v0.2.45) (2025-01-14)




### Bug Fixes:

* ensure that referenced fields are joined in agg queries

## [v0.2.44](https://github.com/ash-project/ash_sql/compare/v0.2.43...v0.2.44) (2025-01-06)




### Bug Fixes:

* filter query by source record ids when lateral joining

* use `normalize` for string length

* use right value for resource aggregate default in sort (#85)

* handle resource aggregate with function default in sort (#84)

## [v0.2.43](https://github.com/ash-project/ash_sql/compare/v0.2.42...v0.2.43) (2024-12-26)




### Bug Fixes:

* return `{:empty, query}` on empty atomic changes

## [v0.2.42](https://github.com/ash-project/ash_sql/compare/v0.2.41...v0.2.42) (2024-12-20)




### Bug Fixes:

* properly bind many to many relationships in aggregates

## [v0.2.41](https://github.com/ash-project/ash_sql/compare/v0.2.40...v0.2.41) (2024-12-12)




### Bug Fixes:

* apply attribute multitenancy on joined resources

* use lateral join for parent_expr many to many joins

* ensure join binding is available for join resource in exists

* add missing pattern for setting group context

## [v0.2.40](https://github.com/ash-project/ash_sql/compare/v0.2.39...v0.2.40) (2024-12-06)




### Improvements:

* various fixes to the methodology behind type determination

## [v0.2.39](https://github.com/ash-project/ash_sql/compare/v0.2.38...v0.2.39) (2024-11-04)




### Bug Fixes:

* properly reference `from_many?` source binding while joining

## [v0.2.38](https://github.com/ash-project/ash_sql/compare/v0.2.37...v0.2.38) (2024-10-29)




### Bug Fixes:

* ensure we join on parent expressions when joining filtered relationships

## [v0.2.37](https://github.com/ash-project/ash_sql/compare/v0.2.36...v0.2.37) (2024-10-28)




### Bug Fixes:

* properly determine join style for parent expressions

* count: use asterisk if not distinct by field is given (#72)

## [v0.2.36](https://github.com/ash-project/ash_sql/compare/v0.2.35...v0.2.36) (2024-10-08)




### Bug Fixes:

* properly handle parent bindings in aggregate references

## [v0.2.35](https://github.com/ash-project/ash_sql/compare/v0.2.34...v0.2.35) (2024-10-07)




### Bug Fixes:

* properly group aggregates together

* don't attempt to add multiple filter statements to a single aggregate

## [v0.2.34](https://github.com/ash-project/ash_sql/compare/v0.2.33...v0.2.34) (2024-09-27)




### Bug Fixes:

* use `NULL` for cases where we get `nil` values. We actually want `nil` here.

## [v0.2.33](https://github.com/ash-project/ash_sql/compare/v0.2.32...v0.2.33) (2024-09-26)




### Bug Fixes:

* don't reorder selects when modifying for subquery presence

## [v0.2.25](https://github.com/ash-project/ash_sql/compare/v0.2.24...v0.2.25) (2024-07-22)




### Bug Fixes:

* track subqueries while selecting atomics

## [v0.2.24](https://github.com/ash-project/ash_sql/compare/v0.2.23...v0.2.24) (2024-07-17)




### Bug Fixes:

* properly determine `parent_as` bindings for nested joins

## [v0.2.23](https://github.com/ash-project/ash_sql/compare/v0.2.22...v0.2.23) (2024-07-17)




### Bug Fixes:

* fix build

* properly expand resource calculation/aggregates in fields

## [v0.2.22](https://github.com/ash-project/ash_sql/compare/v0.2.21...v0.2.22) (2024-07-16)




### Bug Fixes:

* properly adjust calculation expressions before adding to query

* properly traverse nested maps in non-select contexts

* pass correct resource down when adding calculation fields

## [v0.2.21](https://github.com/ash-project/ash_sql/compare/v0.2.20...v0.2.21) (2024-07-16)




### Bug Fixes:

* move `FILTER` outside of `array_agg` aggregation

* properly honor `include_nil?` option on sorted first aggregates

## [v0.2.20](https://github.com/ash-project/ash_sql/compare/v0.2.19...v0.2.20) (2024-07-15)




### Bug Fixes:

* don't set load on anonymous aggregates

## [v0.2.19](https://github.com/ash-project/ash_sql/compare/v0.2.18...v0.2.19) (2024-07-15)




### Bug Fixes:

* match on old return types for `determine_types` code

## [v0.2.18](https://github.com/ash-project/ash_sql/compare/v0.2.17...v0.2.18) (2024-07-15)




### Bug Fixes:

* properly set aggregate query context

## [v0.2.17](https://github.com/ash-project/ash_sql/compare/v0.2.16...v0.2.17) (2024-07-14)




### Improvements:

* use `determine_types/3` in callback

## [v0.2.16](https://github.com/ash-project/ash_sql/compare/v0.2.15...v0.2.16) (2024-07-14)




### Bug Fixes:

* cast atomics when creating expressions

### Improvements:

* support latest format for type determination type

## [v0.2.15](https://github.com/ash-project/ash_sql/compare/v0.2.14...v0.2.15) (2024-07-13)




### Bug Fixes:

* use original field for type signal when selecting atomics

## [v0.2.14](https://github.com/ash-project/ash_sql/compare/v0.2.13...v0.2.14) (2024-07-13)




### Improvements:

* use explicit `NULL` fragment in error type hints

## [v0.2.13](https://github.com/ash-project/ash_sql/compare/v0.2.12...v0.2.13) (2024-07-12)



### Bug Fixes:

* use expression type for atomic updates

## [v0.2.12](https://github.com/ash-project/ash_sql/compare/v0.2.11...v0.2.12) (2024-07-12)




### Bug Fixes:

* properly handle nested `nil` filters in boolean statements

## [v0.2.11](https://github.com/ash-project/ash_sql/compare/v0.2.10...v0.2.11) (2024-07-11)




### Improvements:

* select pkey so data layers don't have to

## [v0.2.10](https://github.com/ash-project/ash_sql/compare/v0.2.9...v0.2.10) (2024-07-08)




### Bug Fixes:

* ensure selected atomics are also reversed

## [v0.2.9](https://github.com/ash-project/ash_sql/compare/v0.2.8...v0.2.9) (2024-07-08)




### Bug Fixes:

* retain original order for atomics statements

## [v0.2.8](https://github.com/ash-project/ash_sql/compare/v0.2.7...v0.2.8) (2024-07-06)




### Improvements:

* handle `{:array, :map}` stored as `:map`

## [v0.2.7](https://github.com/ash-project/ash_sql/compare/v0.2.6...v0.2.7) (2024-06-27)




### Bug Fixes:

* prefer resource's static prefix over current query's prefix

## [v0.2.6](https://github.com/ash-project/ash_sql/compare/v0.2.5...v0.2.6) (2024-06-18)




### Bug Fixes:

* ensure we always honor `atomics_at_binding` option from data layer

## [v0.2.5](https://github.com/ash-project/ash_sql/compare/v0.2.4...v0.2.5) (2024-06-13)




### Bug Fixes:

* properly remap selects on nested subqueries

## [v0.2.4](https://github.com/ash-project/ash_sql/compare/v0.2.3...v0.2.4) (2024-06-13)




### Bug Fixes:

* remap nested selects when sort requires a subquery

* don't create dynamics for map atomics where there are no expressions

### Improvements:

* only use `jsonb_build_object` for expressions, not literals

## [v0.2.3](https://github.com/ash-project/ash_sql/compare/v0.2.2...v0.2.3) (2024-06-06)




### Bug Fixes:

* various fixes to retain lateral join context

## [v0.2.2](https://github.com/ash-project/ash_sql/compare/v0.2.1...v0.2.2) (2024-06-05)




### Bug Fixes:

* carry over tenant in joined queries

## [v0.2.1](https://github.com/ash-project/ash_sql/compare/v0.2.0...v0.2.1) (2024-06-02)




### Improvements:

* select dynamics uses `__new_` prefix

## [v0.2.0](https://github.com/ash-project/ash_sql/compare/v0.1.3...v0.2.0) (2024-05-29)




### Features:

* add auto dispatch of dynamic_expr calls to behaviour module (#33)

* add auto dispatch of dynamic_expr calls to behaviour module

### Bug Fixes:

* match on new & old parameterized types

### Improvements:

* support selecting atomic results into a subquery, and using those as the atomic values

## [v0.1.3](https://github.com/ash-project/ash_sql/compare/v0.1.2...v0.1.3) (2024-05-22)




### Bug Fixes:

* handle anonymous sorting aggregates

* properly set aggregate source binding when adding aggregate calculations

* use period notation to access aggregate context fields (#30)

* use SQL standard = instead of non standard == (#28)

## [v0.1.2](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.20...v0.1.2) (2024-05-10)




## [v0.1.1-rc.20](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.19...v0.1.1-rc.20) (2024-05-08)




### Bug Fixes:

* don't use `fragment("1")` because ecto requires a proper select

## [v0.1.1-rc.19](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.18...v0.1.1-rc.19) (2024-05-05)




### Bug Fixes:

* use calculation context, and set calculation constraints for aggregates

## [v0.1.1-rc.18](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.17...v0.1.1-rc.18) (2024-05-05)




### Bug Fixes:

* don't use `ilike` if its not supported

* use type for now expr if available

## [v0.1.1-rc.17](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.16...v0.1.1-rc.17) (2024-05-02)




### Bug Fixes:

* use manual relationship impl for exists subqueries

## [v0.1.1-rc.16](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.15...v0.1.1-rc.16) (2024-05-01)




### Bug Fixes:

* hydrate & fill template for related queries

## [v0.1.1-rc.15](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.14...v0.1.1-rc.15) (2024-04-29)




### Bug Fixes:

* properly support custom expressions

## [v0.1.1-rc.14](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.13...v0.1.1-rc.14) (2024-04-29)




### Bug Fixes:

* fix argument order in AshSql.Bindings.default_bindings/4

* query_with_atomics pattern matching error

* fix argument order in AshSql.Bindings.default_bindings/4

## [v0.1.1-rc.13](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.12...v0.1.1-rc.13) (2024-04-27)




### Improvements:

* better inner-join-ability detection

## [v0.1.1-rc.12](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.11...v0.1.1-rc.12) (2024-04-26)




### Improvements:

* better type casting logic

## [v0.1.1-rc.11](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.10...v0.1.1-rc.11) (2024-04-23)




### Bug Fixes:

* ensure tenant is properly set in aggregates

* properly pass context through when expanding calculations in aggregates

## [v0.1.1-rc.10](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.9...v0.1.1-rc.10) (2024-04-22)




### Improvements:

* optimize `contains` when used with literal strings

## [v0.1.1-rc.9](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.8...v0.1.1-rc.9) (2024-04-22)




### Bug Fixes:

* make `strpos_function` overridable (sqlite uses `instr`)

## [v0.1.1-rc.8](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.7...v0.1.1-rc.8) (2024-04-22)




### Bug Fixes:

* handle non-literal lists in string join

## [v0.1.1-rc.7](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.6...v0.1.1-rc.7) (2024-04-20)




### Bug Fixes:

* ensure that `from_many?` is properly honored

* ensure applied query gets joined

* apply related filter inside of related subquery

## [v0.1.1-rc.6](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.5...v0.1.1-rc.6) (2024-04-12)




### Improvements:

* apply aggregate filters on first join aggregates

## [v0.1.1-rc.5](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.4...v0.1.1-rc.5) (2024-04-11)




### Bug Fixes:

* don't use to_tenant

* loosen elixir requirements

### Improvements:

* automatically wrap fragments in parenthesis

* remove unnecessary parenthesis from builtin fragments

## [v0.1.1-rc.4](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.3...v0.1.1-rc.4) (2024-04-05)




### Improvements:

* loosen ash rc restriction

## [v0.1.1-rc.3](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.2...v0.1.1-rc.3) (2024-04-01)




### Bug Fixes:

* fixes for `ash_postgres`

## [v0.1.1-rc.2](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.1...v0.1.1-rc.2) (2024-04-01)




### Improvements:

* refactoring out and parameterization to support ash_sqlite

## [v0.1.1-rc.1](https://github.com/ash-project/ash_sql/compare/v0.1.1-rc.0...v0.1.1-rc.1) (2024-04-01)




### Improvements:

* remove postgres-specific copy-pasta

## [v0.1.1-rc.0](https://github.com/ash-project/ash_sql/compare/v0.1.0...v0.1.1-rc.0) (2024-04-01)




## [v0.1.0](https://github.com/ash-project/ash_sql/compare/v0.1.0...v0.1.0) (2024-04-01)




### Improvements:

* extract a bunch of things out of AshPostgres
