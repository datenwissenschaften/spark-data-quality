# Architecture

## Design boundaries

The implementation keeps four concerns separate:

1. A `Check` is an immutable expectation definition. It validates its own configuration
   but does not hold a DataFrame or execute Spark.
2. `AggregationPlanner` resolves column and type requirements against the schema. It
   creates deterministic scalar metric expressions and deduplicates compatible metrics.
3. `execute_plan` submits the shared aggregation and copies the one scalar result row
   into Python values.
4. `evaluate_check` interprets those scalar values and creates Pydantic results.

This split makes configuration testable without Spark, keeps cost decisions visible,
and prevents Spark `Column`, schema, session, or context objects from leaking into
serialized reports.

## Check abstraction

Every check exposes a stable `check_type`, description, required columns, and a
JSON-compatible expected constraint. Checks are frozen dataclasses. A caller may assign
a stable `check_id`; otherwise the suite derives one from check type and ordered index.

Construction rejects invalid configurations such as empty allowed sets, mixed allowed
value types, empty regular expressions, non-finite range bounds, and contradictory
row-count bounds. Conditions that depend on a DataFrame schema are resolved by the
planner. JVM regular-expression syntax is checked during planning because Python's
regular-expression engine is not Spark's engine.

## Aggregation planning

The planner stores metrics by a semantic key such as `(null_count, column, arguments)`.
If checks request the same metric, they receive the same deterministic alias. Valid
row-level checks also share the total row count. Expressions currently produced are:

- `count(1)` for total rows;
- conditional `sum` expressions for null or invalid counts;
- `count(column)` and exact `countDistinct(column)` for uniqueness;
- conditional comparisons, `isin`, and `rlike` for built-in predicates.

Known-invalid expressions are removed before aggregation. Missing columns, incompatible
Spark types, decimal/float bound mismatches, map uniqueness, and malformed JVM regexes
become check diagnostics. Other valid checks still enter and complete the aggregate.
JVM pattern compilation is a driver call through the existing Spark context and is not
a DataFrame action.

All expressions are submitted in one `DataFrame.agg` call. This is one library-level
Spark action and one logical aggregate query. Exact distinct aggregation can still make
Spark produce shuffle exchanges and multiple execution stages. The metadata deliberately
reports aggregate actions and expression counts, not an inferred number of Spark jobs or
stages.

A representative local Spark 4.1 plan containing total count, conditional sums, and
exact distinct count has one source scan node but multiple aggregate nodes, exchanges,
and stages. That observation verifies the current plan shape; it is not a guarantee that
Spark will always choose one physical scan for every source and optimizer version.
`tests/integration/test_planning.py::test_shared_aggregation_reads_the_source_exactly_once`
checks this mechanically by counting Catalyst leaf nodes on the pre-AQE physical plan
(`DataFrame._jdf.queryExecution().sparkPlan().collectLeaves()`), which is stable across
Spark versions, rather than asserting on exact operator names. Run
`dataframe.agg(*exprs).explain(mode="formatted")` directly during development to inspect
a specific plan by hand.

Schema checks have no aggregate metrics. A suite containing only schema checks performs
no Spark action.

## Spark execution

The executor calls `first()` on the aggregate DataFrame and copies that single `Row` to
a dictionary. Source data is never converted to pandas, iterated in Python, or collected
to the driver. Spark SQL expressions are used instead of Python UDFs.

Planning errors that are predictable from the schema become result diagnostics. Spark
execution exceptions are allowed to propagate: an unavailable cluster, invalid runtime
state, or Spark engine failure is different from a data-quality result and should retain
its actionable exception. Because row checks share an action, an unexpected Spark
execution failure can still fail the whole suite call. Failure isolation covers errors
the planner can identify before execution.

The same propagate-rather-than-swallow policy applies to an unrecognized `Check`
subclass. `AggregationPlanner._prepare` and `evaluate_check` both dispatch on the
built-in check types with explicit `isinstance` chains and raise `TypeError` for
anything else, instead of returning an `ERROR` result. `Check` is public and abstract
so users can read its contract, but the planner and evaluator are effectively closed to
the built-in set; adding a genuinely new check type requires extending both. This is a
programming-defect signal, consistent with the ERROR-vs-exception policy above, not a
data-quality outcome.

## Result model

`SuiteReport` contains ordered `CheckResult` values and `ExecutionMetadata`. Fields such
as affected rows, total rows, and failure fraction are optional because they do not
apply to schema checks. All public report objects are frozen Pydantic models and support
`model_dump`, `model_dump_json`, and normal Pydantic validation.

Checks do not expose individual Spark execution durations because they share the same
action. Execution metadata records planning, shared Spark execution, and result
evaluation durations separately. Suite total duration is the end-to-end wall time.

Suite status is deterministic:

1. `ERROR` if any check is `ERROR`;
2. otherwise `FAIL` if any check is `FAIL`;
3. otherwise `PASS`.

## PASS, FAIL, and ERROR

`PASS` means a valid expectation was evaluated and satisfied. `FAIL` means a valid
expectation was evaluated and the observed data did not satisfy it. A Spark type that
does not equal `HasType.expected_type` is therefore `FAIL`.

`ERROR` means evaluation cannot validly answer the expectation. Missing required
columns for dependent checks and incompatible input types are current examples. A
missing column is `FAIL` for `ColumnExists`, because that check can answer its
expectation directly. An `ERROR` contains a
bounded diagnostic code, message, column, and small details mapping; it never embeds a
Spark stack trace.

Programming defects and unexpected Spark failures are not converted to a generic
`ERROR`. They propagate so pipeline infrastructure and developers can handle the real
failure.

## Null and empty-input semantics

`NotNull` is the only built-in value check that treats null as a violation. `Unique`,
`InRange`, `AllowedValues`, and `MatchesRegex` ignore nulls and compose with `NotNull`.
This avoids making one check silently imply another expectation.

NaN is not SQL null, so it passes `NotNull`. `Unique` follows Spark exact-distinct
semantics: repeated NaNs count as duplicates. `InRange` adds an explicit `isnan`
predicate for float and double columns, making NaN invalid even for a lower-only bound.
Infinity participates in normal bound comparisons.

On an empty DataFrame, all value checks pass with zero affected rows and a failure
fraction of `None`, because there is no positive denominator. `ColumnExists` and
`HasType` still use the declared schema. `RowCount` passes or fails according to its
configured bounds.

For null-ignoring checks, `evaluated_rows` is the non-null count and is the failure-rate
denominator. `NotNull` uses the complete row count. Pydantic validates that affected
rows cannot exceed evaluated rows and that any fraction equals the reported counts.

For `Unique` and `UniqueKey`, `affected_rows` is the duplicate excess: the non-null row
count minus the exact distinct count. It is stable and aggregate-friendly; it is not the
number of rows that take part in a duplicate group. Spark normalizes NaN for exact
distinct aggregation, so two NaNs contribute one excess duplicate. Nulls never do.

## Check configuration semantics

Range bounds must be finite. Positive and negative infinity in the data are compared
normally, so they pass only when a configured bound does not exclude them. Decimal
columns accept `Decimal` or integer bounds; float bounds are rejected to avoid silent
precision loss.

`HasType` compares Spark `DataType` objects directly. It does not group byte, short,
integer, and long columns into one family, and decimal precision and scale are part of
equality.

Regex patterns follow Java's regular-expression syntax because Spark evaluates `rlike`
on the JVM. A malformed pattern becomes an `INVALID_REGEX` result and never enters the
shared aggregate.

Large `AllowedValues` sets become literal `isin` expressions. When the allowed domain
contains thousands of values, join a reference table outside this library instead.

## Profiling execution

Profiling builds one shared scalar aggregate for all selected numeric and string
columns. It collects one scalar row. Frequent string values require grouped queries;
each query excludes null, uses deterministic ordering, applies `limit(top_k)`, and only
then collects. `top_k` is capped at 100, so collected category output is bounded even
for high-cardinality columns.

Numeric profiles contain null and distinct counts, minimum, maximum, mean, and sample
standard deviation; float and double profiles also contain `nan_count`. String profiles
contain null and distinct counts, minimum and maximum lengths, and the bounded frequent
values. Other selected types are rejected before execution. Spark's aggregate semantics
are preserved: NaN sorts above finite values and may make the maximum, mean, or standard
deviation NaN, and infinities can likewise produce non-finite aggregates.

Decimal statistics remain `Decimal`; non-finite float results are normalized to string
tokens before serialization. This prevents JSON from emitting non-standard bare `NaN`
or `Infinity` constants.

`standard_deviation` is reported as `float` even for a `DecimalType` column, because
`F.stddev_samp` always returns `DoubleType` in Spark regardless of its input column
type; `minimum`, `maximum`, and `mean` remain `Decimal` for that same column. This mixed
typing inside one `NumericStatistics` instance is Spark's own aggregate-function
typing, not something this library converts, and it is covered by
`test_decimal_profile_retains_exact_decimal_values`.

## Fugue integration boundary

`spark_data_quality.fugue` (optional `fugue` extra) exists to let a caller pass a
non-PySpark, Fugue-recognized dataframe to `QualitySuite`/`profile` without
hand-writing the Spark conversion, not to run checks on multiple execution engines.

The boundary was chosen after inspecting Fugue 0.9.7's actual public surface
(`fugue.api`) rather than assumed from memory. Two functions make the whole
integration possible and were confirmed by direct experimentation before writing
any code:

- `fugue.api.as_fugue_engine_df(engine, df, schema=None)` converts an
  arbitrary Fugue-recognized dataframe into an engine-bound Fugue `DataFrame`.
- `fugue.api.get_native_as_df(...)` unwraps that back to the engine's native
  dataframe type.

Constructing `fugue_spark.SparkExecutionEngine(spark_session=...)` with the
existing check's `dataframe.sparkSession` (or a caller-supplied session) and
running both calls was verified to:

1. Return the exact same object, unchanged, when the input is already a native
   PySpark `DataFrame` (`native2 is sdf` held in testing) — so the optimized
   native path pays no conversion cost.
2. Bind the resulting Spark `DataFrame` to the supplied `SparkSession`
   (`native.sparkSession is spark` held in testing), never creating or
   stopping a session of its own.

Given that result, the smallest useful, technically honest integration is:
**convert at the boundary, then reuse the unmodified native execution path.**
The alternative considered and rejected — giving each check type its own
Fugue-native implementation so it could run unmodified on pandas, DuckDB, or
Polars — was rejected because every built-in check's semantics are
deliberately Spark-specific (JVM `rlike` regex evaluation, Spark's exact
`DataType` equality, `stddev_samp`'s fixed `DoubleType` return, Spark's NaN
vs. NULL distinction). Reimplementing that per engine would either diverge
silently between engines or become a large second maintenance surface for
this project's scope. Because there is only one execution semantics behind
the boundary (Spark's), the check semantics in this document hold by
construction for every input — every built-in check behaves identically
regardless of which side of the Fugue boundary the input arrived from.

The concrete pandas-conversion caveats documented in
`spark_data_quality/fugue.py` (float `NaN` vs. SQL `NULL`, integer-column
upcasting, and the `PySparkTypeError` on a null inside a schema-declared
integral column via row-oriented input) were each reproduced directly against
the installed `fugue[spark]==0.9.7` package before being written down, and are
each covered by a corresponding assertion in `tests/integration/test_fugue.py`.

Pass an explicit Fugue `schema` string, or use a native PySpark `DataFrame`,
when a column's exact type or null semantics must be preserved.

## Limitations

- Exact `countDistinct` can cause an expensive shuffle on high-cardinality columns.
- Top-value profiling performs one bounded grouped action per selected string column.
- Validation reports aggregate failures but no failing source-row samples.
- JVM regex prevalidation uses the classic PySpark JVM gateway; Spark Connect is not
  supported.
- Durations are wall-clock observations, not stable benchmark measurements.
- `spark_data_quality.fugue` converts its input to Spark first; it never runs checks
  natively on pandas, DuckDB, Polars, or another Fugue engine.

Useful next steps are configurable approximate distinct counts, cross-column predicates,
bounded failing-row samples with explicit privacy controls, and a second execution group
for checks that cannot share scalar aggregation. A CLI is not planned until it provides
value beyond the Python API.
