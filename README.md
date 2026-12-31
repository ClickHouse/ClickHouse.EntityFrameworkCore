<p align="center">
<img src=".static/logo.svg" width="200px" align="center">
<h1 align="center">ClickHouse Entity Framework Core Provider</h1>
</p>
<br/>
<p align="center">
<a href="https://www.nuget.org/packages/ClickHouse.EntityFrameworkCore">
<img alt="NuGet Version" src="https://img.shields.io/nuget/v/ClickHouse.EntityFrameworkCore">
</a>

<a href="https://www.nuget.org/packages/ClickHouse.EntityFrameworkCore">
<img alt="NuGet Downloads" src="https://img.shields.io/nuget/dt/ClickHouse.EntityFrameworkCore">
</a>

<a href="https://github.com/ClickHouse/ClickHouse.EntityFrameworkCore/actions/workflows/tests.yml">
<img src="https://github.com/ClickHouse/ClickHouse.EntityFrameworkCore/actions/workflows/tests.yml/badge.svg?branch=main">
</a>

<a href="https://codecov.io/gh/ClickHouse/ClickHouse.EntityFrameworkCore">
<img src="https://codecov.io/gh/ClickHouse/ClickHouse.EntityFrameworkCore/graph/badge.svg">
</a>

</p>

The official Entity Framework Core provider for [ClickHouse](https://clickhouse.com/), built on top of [ClickHouse.Driver](https://github.com/ClickHouse/clickhouse-cs).

Detailed documentation is available on the [ClickHouse website](https://clickhouse.com/docs/integrations/csharp#orm-support-ef-core).

## Getting Started

```csharp
await using var ctx = new AnalyticsContext();

var topPages = await ctx.PageViews
    .Where(v => v.Date >= new DateOnly(2024, 1, 1))
    .GroupBy(v => v.Path)
    .Select(g => new { Path = g.Key, Views = g.Count() })
    .OrderByDescending(x => x.Views)
    .Take(10)
    .ToListAsync();

public class AnalyticsContext : DbContext
{
    public DbSet<PageView> PageViews { get; set; }

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse("Host=localhost;Port=9000;Database=analytics");
}

public class PageView
{
    public long Id { get; set; }
    public string Path { get; set; }
    public DateOnly Date { get; set; }
    public string UserAgent { get; set; }
}
```

## Supported Types

| Category | ClickHouse Types | CLR Types |
|---|---|---|
| **Integers** | `Int8`/`Int16`/`Int32`/`Int64`, `UInt8`/`UInt16`/`UInt32`/`UInt64` | `sbyte`, `short`, `int`, `long`, `byte`, `ushort`, `uint`, `ulong` |
| **Big integers** | `Int128`, `Int256`, `UInt128`, `UInt256` | `BigInteger` |
| **Floats** | `Float32`, `Float64`, `BFloat16` | `float`, `double` |
| **Decimals** | `Decimal(P,S)`, `Decimal32(S)`, `Decimal64(S)`, `Decimal128(S)`, `Decimal256(S)` | `decimal` or `ClickHouseDecimal` (use `ClickHouseDecimal` for Decimal128/256 to avoid .NET decimal overflow) |
| **Bool** | `Bool` | `bool` |
| **Strings** | `String`, `FixedString(N)` | `string` |
| **Enums** | `Enum8(...)`, `Enum16(...)` | `string` or C# `enum` |
| **Date/time** | `Date`, `Date32`, `DateTime`, `DateTime64(P, 'TZ')` | `DateOnly`, `DateTime`, `DateTimeOffset` (see [below](#datetimeoffset)) |
| **Time** | `Time`, `Time64(N)` | `TimeSpan` |
| **UUID** | `UUID` | `Guid` |
| **Network** | `IPv4`, `IPv6` | `IPAddress` |
| **Arrays** | `Array(T)` | `T[]` or `List<T>` |
| **Maps** | `Map(K, V)` | `Dictionary<K,V>` |
| **Tuples** | `Tuple(T1, ...)` | `Tuple<...>` or `ValueTuple<...>` |
| **Variant** | `Variant(T1, T2, ...)` | `object` |
| **Dynamic** | `Dynamic` | `object` |
| **JSON** | `Json` | `JsonNode` or `string` |
| **Geographic** | `Point`, `Ring`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon`, `Geometry` | `Tuple<double,double>` and arrays thereof; `object` for Geometry |
| **Wrappers** | `Nullable(T)`, `LowCardinality(T)` | Unwrapped automatically |

Without `HasColumnType`, a nullable scalar value type inside an array, a `Dictionary` value or a tuple item maps to `Nullable(T)`: `int?[]` and `List<int?>` map to `Array(Nullable(Int32))`, `Dictionary<string, int?>` maps to `Map(String, Nullable(Int32))`, and `(int?, string)` maps to `Tuple(Nullable(Int32), String)`. A `Dictionary` key and a nullable tuple such as `(int, int)?` do not get `Nullable`, because ClickHouse does not allow a Nullable Map key or `Nullable(Tuple(...))`.

### DateTimeOffset

A `DateTimeOffset` property maps to `DateTime64(7, 'UTC')` by default:

```csharp
public class Reading
{
    public long Id { get; set; }
    public DateTimeOffset RecordedAt { get; set; }   // DateTime64(7, 'UTC')
}
```

**The offset is not stored.** ClickHouse stores an instant and has no type for an offset. The provider writes the correct instant for any offset, and a value comes back as the same instant with the offset `+00:00`. Filters and `OrderBy` compare instants, so these two values match the same row:

```csharp
var a = new DateTimeOffset(2026, 1, 15, 10, 0, 0, TimeSpan.FromHours(5));
var b = new DateTimeOffset(2026, 1, 15,  5, 0, 0, TimeSpan.Zero);
```

To keep the offset, store it in a second column. To store the full value as text, use `HasConversion<string>()`; `HasColumnType("String")` alone is not sufficient, because it adds no converter. A column with a converter is read-only for now, because `SaveChanges` does not apply value converters ([#54](https://github.com/ClickHouse/ClickHouse.EntityFrameworkCore/issues/54)).

**Column types.** The offset of the column must always be zero:

| Column type | `DateTimeOffset` |
|---|---|
| `DateTime64(P, 'UTC')`, `DateTime('UTC')` | Supported |
| `DateTime64(P, 'Fixed/UTC+00:00:00')`, `DateTime('Fixed/UTC+00:00:00')` | Supported |
| `DateTime64(P)`, `DateTime` | Supported. The provider types the query parameter as `'UTC'`, so a filter does not depend on `session_timezone`. |
| Any other timezone, for example `'Asia/Tokyo'`, `'Europe/London'`, `'Etc/UTC'` or `'Fixed/UTC+05:30:00'` | Not supported. EF Core throws an exception when it builds the model. |

The same rule applies to a `DateTimeOffset` inside an `Array`, `Map` or `Tuple`. For a column with another timezone, the driver returns a local time without its offset, and a local time can be two instants when the clocks go back. For such a column, map the property as `DateTime`, or change the timezone of the column. This `ALTER` keeps the instants and does not write the data again. Use the precision that the column has:

```sql
ALTER TABLE readings MODIFY COLUMN RecordedAt DateTime64(6, 'UTC')
```

The provider knows only the column type in your model. If the model has `'UTC'` and the table has `'Asia/Tokyo'`, the values that you read are 9 hours off, and there is no error.

**Precision.** Precision 7 is one .NET tick (100 ns), so a value keeps all its digits. A smaller precision drops the digits below it, in the column and in a value that you compare with it. Before 1970, driver 1.5.0 rounds up in the column, so a filter with the full value does not find the row:

```csharp
b.Property(e => e.RecordedAt).HasPrecision(3);                         // DateTime64(3, 'UTC')
b.Property(e => e.RecordedAt).HasColumnType("DateTime64(3, 'UTC')");   // the same
```

**Range.** A precision of 7 or less holds all `DateTimeOffset` values. Other types hold fewer dates: precision 9 holds 1677 to 2262, precision 8 ends in 4892, and `DateTime` holds 1970 to 2106. For a value outside the range, `SaveChanges` and `BulkInsertAsync` throw an exception, also inside an `Array`, `Map` or `Tuple`. A constant in a query throws too, for example `e.CreatedAt <= DateTimeOffset.MaxValue` for a `DateTime` column. The provider does not check a query parameter, and the result then depends on the ClickHouse version: on 26.3 and older, a date after 2106 in a filter on a `DateTime` column becomes a different date.

With a precision of 7 or less, `DateTimeOffset.MinValue` and `MaxValue` work as the open ends of a range filter on ClickHouse 26.7 and later. An older server reads a date outside 1900 to 2299 in a query as the nearest end of that range, so such a filter does not find a row that stores `MinValue` or `MaxValue`.

`DateTimeOffset` members such as `.Year` and `.UtcDateTime` do not translate to SQL yet ([#55](https://github.com/ClickHouse/ClickHouse.EntityFrameworkCore/issues/55)).

## Current Status

This provider is in active development. It supports **LINQ queries**, **inserts**, **table engine configuration**, and **migrations** — you can define ClickHouse tables with engine-specific settings, create them via `dotnet ef migrations` or `EnsureCreated`, query with LINQ, and write data via `SaveChanges`.

### LINQ Queries

`Where`, `OrderBy`, `Take`, `Skip`, `Select`, `First`, `Single`, `Any`, `Count`, `Distinct`, `AsNoTracking`

`Contains` over a captured collection (`Where(x => ids.Contains(x.Id))`) sends the whole collection as one `Array(T)` parameter: ``x.Id IN {ids:Array(Int64)}``. With one parameter for each element, ClickHouse refuses a request with more than 1,000 fields (`http_max_fields`), so a list of about 1,000 values fails. The array has the store type of the column. Any `IEnumerable<T>` works, and a null collection matches no rows, as in EF Core. The provider sends one parameter for each element for a nullable column, for an element type with a value converter (for example an enum), and for element types that the driver does not format inside an array, such as `TimeSpan`. To get one parameter for each element, use `EF.MultipleParameters(ids)` for one query or `UseParameterizedCollectionMode(ParameterTranslationMode.MultipleParameters)` for all queries; `EF.Constant(ids)` writes the values into the SQL. One parameter value can have at most `http_max_field_value_size` bytes (128 KiB by default), and the driver sends parameters URL-encoded in the URL, so a comma counts as 3 bytes. That is about 10,000 `Int64` values of 10 digits, 5,900 of 19 digits, or 2,900 GUIDs. A longer list fails with `HTML Form Exception: Field value too long`. To raise the limit, set `http_max_field_value_size` in the `default` profile of the server configuration and restart the server; the setting has no effect in the connection string. Add `UseFormDataParameters=true` to the connection string too, so that the driver sends the parameters in the request body: in the URL, `http_max_uri_size` (1 MiB by default) also applies.

### Joins

`Join` (INNER JOIN), `GroupJoin` + `SelectMany` + `DefaultIfEmpty` (LEFT JOIN), `SelectMany` (CROSS JOIN), and self-joins. Joining a local sequence (`int[]`, `string[]`, `byte[]`) also works, as does `Contains` against a local collection (`T[]`, `List<T>`, and the `ICollection`/`IList`/`IReadOnlyList` interfaces), which becomes an `IN` predicate.

`Include` / `ThenInclude` load reference and collection navigations, over more than one level.

ClickHouse returns column defaults (`0`, `""`) instead of `NULL` for unmatched LEFT JOIN rows unless `join_use_nulls=1` is set. The provider adds this setting to each statement that it sends, so LEFT JOIN gives the .NET semantics you expect. It does not change the settings of a `ClickHouseConnection` or `ClickHouseDataSource` that you give to `UseClickHouse`, so a command that you create yourself on that connection does not get the setting. If the connection settings already set `join_use_nulls`, the provider keeps that value. To opt out, use `DisableJoinNullSemantics()`:

```csharp
optionsBuilder.UseClickHouse("Host=localhost", o => o.DisableJoinNullSemantics());
```

### Subqueries

`Contains` over an `IQueryable` (`IN (SELECT …)`), `Any` (`EXISTS`), `All`, correlated scalar subqueries in a projection, and subqueries in `FROM`.

ClickHouse returns `NULL` from a scalar subquery that matches no rows, where standard SQL `COUNT` returns `0`. The provider wraps `COUNT` and `SUM` scalar subqueries in `ifNull(…, 0)` when the target CLR type is a non-nullable value type, so a customer with no orders projects `0` rather than throwing.

### Set Operations

`Concat` (`UNION ALL`), `Union` (`UNION DISTINCT`), `Intersect`, and `Except`, including chained and nested combinations. ClickHouse leaves `union_default_mode` empty and rejects a bare `UNION`, so the provider always emits an explicit `ALL` or `DISTINCT` modifier.

### GROUP BY & Aggregates

`GroupBy` with `Count`, `LongCount`, `Sum`, `Average`, `Min`, `Max` — including `HAVING` (`.Where()` after `.GroupBy()`), multiple aggregates in a single projection, and `OrderBy` on aggregate results.

### String Methods

`Contains`, `StartsWith`, `EndsWith`, `IndexOf`, `Replace`, `Substring`, `Trim`/`TrimStart`/`TrimEnd`, `ToLower`, `ToUpper`, `Length`, `IsNullOrEmpty`, `Concat` (and `+` operator)

### Math Functions

`Math.Abs`, `Floor`, `Ceiling`, `Round`, `Truncate`, `Pow`, `Sqrt`, `Cbrt`, `Exp`, `Log`, `Log2`, `Log10`, `Sign`, `Sin`, `Cos`, `Tan`, `Asin`, `Acos`, `Atan`, `Atan2`, `RadiansToDegrees`, `DegreesToRadians`, `IsNaN`, `IsInfinity`, `IsFinite`, `IsPositiveInfinity`, `IsNegativeInfinity` — with both `Math` and `MathF` overloads.

### Date/Time Functions

The ClickHouse `toStartOf*` family is exposed through `EF.Functions`, so you can bucket and truncate timestamps directly in queries, including in `GROUP BY`:

`ToStartOfYear`, `ToStartOfQuarter`, `ToStartOfMonth`, `ToStartOfWeek` (with an optional ClickHouse week `mode`), `ToStartOfDay`, `ToStartOfHour`, `ToStartOfMinute`, `ToStartOfSecond`, `ToStartOfFiveMinutes`, `ToStartOfTenMinutes`, `ToStartOfFifteenMinutes`, and the general `ToStartOfInterval(source, value, unit)`.

```csharp
// Truncate to the start of the month
var monthly = await ctx.Events
    .Select(e => EF.Functions.ToStartOfMonth(e.Timestamp))
    .ToListAsync();

// Bucket into 15-minute intervals and count per bucket
var buckets = await ctx.Events
    .GroupBy(e => EF.Functions.ToStartOfInterval(e.Timestamp, 15, ClickHouseInterval.Minute))
    .Select(g => new { Bucket = g.Key, Count = g.Count() })
    .ToListAsync();
```

`ToStartOfInterval` takes a `ClickHouseInterval` unit (`Second`, `Minute`, `Hour`, `Day`, `Week`, `Month`, `Quarter`, `Year`) — from the `ClickHouse.EntityFrameworkCore.Metadata` namespace — and emits `toStartOfInterval(source, toInterval<unit>(value))`. The unit must be an inline enum constant. The interval size and optional `ToStartOfWeek` mode may be literals or captured query parameters, but cannot depend on values from the current row.

Input and return types follow ClickHouse. The calendar buckets (`ToStartOfYear`/`Quarter`/`Month`/`Week`) return `Date`; `ToStartOfDay` and the hour/minute buckets return `DateTime`; `ToStartOfSecond` returns `DateTime64`. They all accept `DateTime` and `DateTime64` columns, and the plain truncation functions also accept `DateOnly` (Date/Date32). `ToStartOfInterval` is the exception: older ClickHouse rejects a `DateOnly` (Date/Date32) source with `Illegal type Date32 of 1st argument` while recent versions accept it. Prefer a `DateTime`/`DateTime64` column for interval bucketing.

> **Date range:** those default result types (`Date`, `DateTime`) only span 1970–2149/2106, so ClickHouse **narrows values outside that window** — a pre-1970 date is clamped to the epoch (calendar buckets) or wraps around (sub-day/interval buckets). From ClickHouse 26.11, `ToStartOfInterval` on a `DateTime64` column returns `DateTime64` and keeps the value. To preserve the full range, enable [`enable_extended_results_for_datetime_functions`](https://clickhouse.com/docs/operations/settings/settings#enable_extended_results_for_datetime_functions) for your session — e.g. add `set_enable_extended_results_for_datetime_functions=1` to the connection string — which makes ClickHouse return `Date32`/`DateTime64` instead.

`ToStartOfWeek` defaults to ClickHouse week mode `0` (Sunday-based); pass a `mode` to change it.

### INSERT via SaveChanges

`SaveChanges` supports INSERT operations using the driver's native `InsertBinaryAsync` API — RowBinary encoding with GZip compression, far more efficient than parameterized SQL.

```csharp
await using var ctx = new AnalyticsContext();

ctx.PageViews.Add(new PageView
{
    Id = 1,
    Path = "/home",
    Date = new DateOnly(2024, 6, 15),
    UserAgent = "Mozilla/5.0"
});

await ctx.SaveChangesAsync();
```

Entities transition from `Added` to `Unchanged` after save, just like any other EF Core provider.

**Batch size** is configurable (default 1000) — controls how many entities are accumulated before flushing to ClickHouse:

```csharp
optionsBuilder.UseClickHouse("Host=localhost", o => o.MaxBatchSize(5000));
```

### Bulk Insert

For high-throughput loads that don't need change tracking, use `BulkInsertAsync`:

```csharp
var events = Enumerable.Range(0, 100_000)
    .Select(i => new PageView { Id = i, Path = $"/page/{i}", Date = DateOnly.FromDateTime(DateTime.Today) });

long rowsInserted = await ctx.BulkInsertAsync(events);
```

This calls `InsertBinaryAsync` directly, bypassing EF Core's change tracker entirely. Entities are **not** tracked after insert.

### JSON Columns

The provider supports ClickHouse's `Json` column type, mapping to `System.Text.Json.Nodes.JsonNode` or `string`.

```csharp
using System.Text.Json.Nodes;

public class Event
{
    public long Id { get; set; }
    public JsonNode? Payload { get; set; }
}

// In OnModelCreating:
entity.Property(e => e.Payload).HasColumnType("Json");
```

Reading and writing JSON works through both `SaveChanges` and `BulkInsertAsync`:

```csharp
ctx.Events.Add(new Event
{
    Id = 1,
    Payload = JsonNode.Parse("""{"action": "click", "x": 100, "y": 200}""")
});
await ctx.SaveChangesAsync();

var ev = await ctx.Events.Where(e => e.Id == 1).SingleAsync();
string action = ev.Payload!["action"]!.GetValue<string>(); // "click"
```

If you prefer working with raw JSON strings, map the property as `string` with a `Json` column type — the provider will store and retrieve the raw JSON string as-is:

```csharp
public class Event
{
    public long Id { get; set; }
    public string? Payload { get; set; }  // raw JSON string
}

entity.Property(e => e.Payload).HasColumnType("Json");
```

#### Querying JSON paths

Indexing a `JsonNode` property translates to ClickHouse's native dot and subscript syntax, so filters and projections run on the server:

```csharp
// WHERE CAST(`e`.`payload`.`age` AS Int32) > 20
//   AND CAST(`e`.`payload`.`username` AS String) = 'alice_dev'
var users = await ctx.Events
    .Where(e => (int)e.Payload!["age"]! > 20
             && e.Payload!["username"]!.GetValue<string>() == "alice_dev")
    .ToListAsync();
```

Paths nest to any depth (`e.Payload!["meta"]!["runtime"]!["cpu_limit"]!`), and array subscripts work too — the provider converts the 0-based .NET index to ClickHouse's 1-based one, so `["orders"]![0]` emits `.orders[1]`.

Both `.GetValue<T>()` and an explicit cast emit a `CAST(… AS <storeType>)`, with the store type taken from the target CLR type. Keys and array indices must be compile-time constants. A variable key does not translate: in a `Where` it throws, and it can only be client-evaluated in a final `Select`.

#### `simpleJSON*` functions

For JSON held in a **`String`** column (not the native `Json` type), use the `EF.Functions` helpers, which map to ClickHouse's `simpleJSON*` family:

```csharp
var clicks = await ctx.Logs
    .Where(l => EF.Functions.SimpleJsonExtractString(l.RawPayload, "action") == "click")
    .ToListAsync();
```

`SimpleJsonExtractBool`, `SimpleJsonExtractFloat`, `SimpleJsonExtractInt`, `SimpleJsonExtractRaw`, `SimpleJsonExtractString`, `SimpleJsonExtractUInt`, `SimpleJsonHas`.

**Limitations:**

- **No owned entity mapping** — `.ToJson()` / `StructuralJsonTypeMapping` is not supported. JSON columns are opaque `JsonNode` or `string` values.
- **`JsonElement` / `JsonDocument` not supported** — only `JsonNode` and `string` CLR types are mapped.
- **NULL semantics** — ClickHouse's JSON type returns `{}` (empty object) for NULL values rather than SQL NULL. A row inserted with `Data = null` will read back as an empty `JsonNode`, not `null`.
- **Integer precision** — ClickHouse JSON stores all integers as `Int64` unless the path is typed otherwise. When inspecting a materialized `JsonNode` in memory, use `GetValue<long>()` rather than `GetValue<int>()`. This does not apply to a translated path query, where `GetValue<int>()` emits an explicit `CAST(… AS Int32)` that the server applies.

### Table Engine Configuration

Configure ClickHouse table engines, ordering, partitioning, and more via EF Core's fluent API:

```csharp
modelBuilder.Entity<SensorReading>(b =>
{
    b.HasKey(e => e.Id); // becomes ORDER BY (the ClickHouse primary key) when no explicit ORDER BY is set
    b.Property(e => e.Temperature).HasCodec("Delta, ZSTD");
    b.Property(e => e.Location).HasColumnComment("Installation site");
    b.HasIndex(e => e.Timestamp)
        .HasSkippingIndexType("minmax")
        .HasGranularity(4);
    b.ToTable("sensor_readings", t => t
        .HasReplacingMergeTreeEngine("Version")
        .WithOrderBy("Id", "Timestamp")
        .WithPartitionBy("toYYYYMM(Timestamp)")
        .WithPrimaryKey("Id")
        .WithTtl("Timestamp + INTERVAL 1 YEAR")
        .WithSetting("index_granularity", "4096"));
});
```

**Supported engines:** `MergeTree`, `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `VersionedCollapsingMergeTree`, `GraphiteMergeTree`, `Log`, `TinyLog`, `StripeLog`, `Memory`

**Column-level DDL:** `.HasCodec("Delta, ZSTD")`, `.HasColumnTtl("expr")`, `.HasColumnComment("text")`

**Data-skipping indices:** `.HasSkippingIndexType("minmax")`, `.HasGranularity(4)`, `.HasSkippingIndexParams("100")`

**Engine settings:** `.WithSetting("index_granularity", "4096")` — any ClickHouse setting as a key-value pair

**Default behavior:** If no engine is configured, the provider defaults to `MergeTree` with the EF primary key as `ORDER BY`.

**Primary key vs sorting key:** In ClickHouse the `ORDER BY` (sorting key) *is* the primary key, so `HasKey` alone is sufficient: it becomes `ORDER BY`. Only use `.WithPrimaryKey(...)` when you need the primary index to differ from the sort order (for example a `SummingMergeTree`/`AggregatingMergeTree` rollup with a long `ORDER BY` but a narrow index). ClickHouse requires the primary key to be a prefix of the `ORDER BY` columns.

### Reading merged rows with `FINAL`

ClickHouse merges the rows of `ReplacingMergeTree`, `CollapsingMergeTree` and the other merging engines in the background, at a time that you cannot control. Until a merge occurs, a query can return more than one row for the same sorting key. Call `Final()` on a `DbSet` to add the [`FINAL` modifier](https://clickhouse.com/docs/sql-reference/statements/select/from#final-modifier) to its table in the query. ClickHouse then applies the merge logic of the table engine at query time, for example one row for each sorting key of a `ReplacingMergeTree` table:

```csharp
var readings = await context.SensorReadings
    .Final()
    .Where(r => r.Location == "Lab 1")
    .ToListAsync();
```

```sql
SELECT ... FROM `sensor_readings` AS `s` FINAL WHERE `s`.`Location` = 'Lab 1'
```

- `FINAL` applies to all tables of the entity type (TPT, TPC and entity splitting), but not to other entity types in the query. Navigations, `Include` and owned types in other tables read their tables without `FINAL`. Call `Final()` on each `DbSet` that needs it, for example on the two sides of a join. `Final()` also works in subqueries and in query filters.
- To apply `FINAL` to all tables that support it, set the ClickHouse `final` setting, for example with `set_final=1` in the connection string.
- ClickHouse rejects `FINAL` on engines that do not merge rows, for example `MergeTree` (the provider default), `Log` and `Memory`, with the `ILLEGAL_FINAL` error. On a view that is not materialized, ClickHouse accepts `FINAL` but ignores it.
- Queries with `FINAL` can be slower than queries without it.

### Replication and Clusters

Each MergeTree family engine builder has `.WithReplication()`. It changes the engine to its Replicated variant, for example `ReplacingMergeTree` to `ReplicatedReplacingMergeTree`. Rows that you write to one replica are then copied to the other replicas of the shard.

```csharp
modelBuilder.Entity<SensorReading>(b =>
{
    b.ToTable("sensor_readings", t => t
        .HasReplacingMergeTreeEngine("Version")
        .WithOrderBy("Id")
        .WithReplication());
});
```

- `.WithReplication()` gives ``ReplicatedReplacingMergeTree(`Version`)``. ClickHouse then uses the server settings `default_replica_path` (by default `/clickhouse/tables/{uuid}/{shard}`) and `default_replica_name` (by default `{replica}`). ClickHouse accepts `{uuid}` only in an `ON CLUSTER` query or in a database with the `Replicated` engine. Thus, with the default settings, use `.WithReplication()` without arguments only together with `UseCluster` (see below) or in a `Replicated` database.
- `.WithReplication("/clickhouse/tables/{shard}/{database}/{table}", "{replica}")` gives ``ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', `Version`)``. Set both values or neither.

If you drop a table and then create it again with the same fixed path, the create fails with `REPLICA_ALREADY_EXISTS` until ClickHouse removes the old replica. By default, ClickHouse waits 8 minutes (`database_atomic_delay_before_drop_table_sec`) before it removes it. A path with `{uuid}` does not have this problem.

A Replicated table ignores an insert that has the same rows as a recent insert into the table (`replicated_deduplication_window`, by default the last 10,000 inserts). Thus, if two `SaveChanges` calls insert the same rows, the table keeps only the rows of the first call. A plain MergeTree table keeps both. To keep both in a Replicated table, add `.WithSetting("replicated_deduplication_window", "0")`.

A Replicated engine copies rows, but it does not create the table on the other replicas. Each statement that creates, changes or drops a table must run on all hosts. There are two ways to do this:

- **`ON CLUSTER`.** Use `UseCluster`. The provider then adds `ON CLUSTER` to the DDL that migrations, `EnsureCreated()` and `EnsureDeleted()` generate: `CREATE`/`DROP DATABASE`, `CREATE`/`DROP`/`RENAME TABLE`, and each `ALTER TABLE` (columns, data-skipping indices and check constraints).

  ```csharp
  optionsBuilder.UseClickHouse(connectionString, o => o.UseCluster("my_cluster"));
  ```

  The cluster must be in the `remote_servers` server setting. You can also use a macro, for example `UseCluster("{cluster}")`. If a host is not available, ClickHouse waits up to `distributed_ddl_task_timeout` (180 seconds by default) and the migration then fails.
- **A database with the `Replicated` engine.** ClickHouse replicates the DDL itself and refuses `ON CLUSTER`, so do not use `UseCluster`. Use `UseReplicatedMigrationsHistoryTable()` instead. In such a database, ClickHouse also refuses an explicit path and replica name, so use `.WithReplication()` without arguments.

The provider writes the applied migrations to the `__EFMigrationsHistory` table. By default, this table is a `MergeTree` table on the server of the connection, so each host has its own history. The two options change this:

- With `UseCluster`, the history table is `ReplicatedMergeTree('/clickhouse/tables/{uuid}', '{shard}-{replica}')`. Its path has no `{shard}`, so all hosts of all shards share one history.
- With `UseReplicatedMigrationsHistoryTable()`, the history table is `ReplicatedMergeTree()` with the server default path and replica name. In a `Replicated` database, ClickHouse refuses a replicated table that the shards share, so each shard has its own history. If the database has more than one shard, run the migrations through the hosts of one shard only. Through a host of another shard, the applied migrations look pending, and the provider tries to apply them again.

In both cases, the provider turns off insert deduplication for the history table, so a migration that you revert and apply again gets its history row back. A host sees a migration as applied when the history row has replicated to it. The provider has no migration lock, so run the migrations from one place at a time.

The options change only how the provider creates the history table. If the table already exists, the provider uses it as it is. To change an existing `MergeTree` history table to a replicated one before you add `UseCluster`, run these statements in the database, on the host that has the full history:

```sql
CREATE TABLE `__EFMigrationsHistory_new` ON CLUSTER 'my_cluster'
(
    `MigrationId` String,
    `ProductVersion` String
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}', '{shard}-{replica}')
ORDER BY (`MigrationId`)
SETTINGS replicated_deduplication_window = 0, replicated_deduplication_window_for_async_inserts = 0;

INSERT INTO `__EFMigrationsHistory_new` SELECT `MigrationId`, `ProductVersion` FROM `__EFMigrationsHistory`;
DROP TABLE IF EXISTS `__EFMigrationsHistory` ON CLUSTER 'my_cluster';
RENAME TABLE `__EFMigrationsHistory_new` TO `__EFMigrationsHistory` ON CLUSTER 'my_cluster';
```

To use other settings for the history table, derive from `ClickHouseHistoryRepository`, override `ConfigureTable`, and register your class with `ReplaceService<IHistoryRepository, YourHistoryRepository>()`.

The provider does not create `Distributed` tables. On ClickHouse Cloud you do not need these settings: ClickHouse Cloud replicates DDL itself and stores MergeTree family tables as `SharedMergeTree`.

### Migrations

The provider supports `dotnet ef migrations` for creating and applying migrations:

```bash
dotnet ef migrations add InitialCreate
dotnet ef database update
```

`EnsureCreated()` / `EnsureDeleted()` also work for quick setup without migrations.

**Supported migration operations:**
- CREATE TABLE with full ENGINE clause (all engine types and their Replicated variants, ORDER BY, PARTITION BY, PRIMARY KEY, SAMPLE BY, TTL, SETTINGS, codecs, comments, data-skipping indices)
- ADD COLUMN, DROP COLUMN, MODIFY COLUMN, RENAME COLUMN, RENAME TABLE
- DROP TABLE, CREATE/DROP INDEX (data-skipping)
- Custom `ClickHouseCreateDatabaseOperation` / `ClickHouseDropDatabaseOperation`
- `ON CLUSTER` on all of the above and on check constraints with `UseCluster` (see [Replication and Clusters](#replication-and-clusters))

**ClickHouse limitations reflected in migrations:**
- ALTER TABLE cannot change engine, replication, ORDER BY, PARTITION BY, or other structural metadata. The provider throws `NotSupportedException` with a clear message
- Foreign keys, unique constraints, and sequences throw `NotSupportedException`
- Primary key add/drop is a no-op (ClickHouse PK is structural, not a constraint)
- Idempotent scripts (`--idempotent`) are not supported (ClickHouse has no conditional SQL blocks)
- Transactions are suppressed (ClickHouse does not support them)

### Not Yet Implemented

- UPDATE / DELETE (ClickHouse mutations are async, not OLTP-compatible)
- Server-generated values — identity columns, `RETURNING`, computed defaults read back after insert
- Reverse engineering / scaffolding (`dotnet ef dbcontext scaffold`)
- Owned entities mapped to JSON (`.ToJson()`)
- Queries that EF Core lowers to `CROSS APPLY` / `OUTER APPLY`, which ClickHouse has no equivalent for. This covers correlated `SelectMany` that selects the outer element or entity, and `Take` inside a collection projection.
- Set operations after a client projection (for example `Union(...).FirstOrDefault()` on a client-evaluated shape)
- `Any(r => r == null)` over an `Array(Array(T))` column. EF Core rewrites the predicate to `Contains(null)` before the provider gets the query, and this rewrite fails with an `ArgumentException`. The predicate is always false, because an element of a nested array is never NULL.
- Ordering by a correlated subquery (for example `OrderBy(c => c.Orders.FirstOrDefault().OrderDate)`), because ClickHouse does not support correlated subqueries in `ORDER BY`

## Building

```bash
dotnet build
dotnet test    # requires Docker (uses Testcontainers)
```

Targets .NET 10.0, EF Core 10.
