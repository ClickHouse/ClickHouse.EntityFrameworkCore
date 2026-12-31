using ClickHouse.EntityFrameworkCore.Extensions;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Storage;
using Xunit;

namespace EFCore.ClickHouse.Tests;

public class DateTimeOffsetEntity
{
    public long Id { get; set; }
    public DateTimeOffset Default { get; set; }
    public DateTimeOffset? Nullable { get; set; }
    public double Value { get; set; }
}

/// <summary>One property for each form of column type that <see cref="DateTimeOffset"/> accepts.</summary>
public class DateTimeOffsetColumnsEntity
{
    public long Id { get; set; }
    public DateTimeOffset Default { get; set; }
    public DateTimeOffset Precision { get; set; }
    public DateTimeOffset Utc { get; set; }
    public DateTimeOffset UtcSeconds { get; set; }
    public DateTimeOffset FixedZero { get; set; }
    public DateTimeOffset NoTimezone { get; set; }
    public DateTimeOffset NoTimezoneSeconds { get; set; }
    public DateTimeOffset NoPrecision { get; set; }
    public DateTimeOffset? NoTimezoneNullable { get; set; }
    public DateTimeOffset Nanoseconds { get; set; }
}

/// <summary><see cref="DateTimeOffset"/> inside composite columns, without a timezone and with precision 9.</summary>
public class DateTimeOffsetCompositeEntity
{
    public long Id { get; set; }
    public DateTimeOffset[] Array { get; set; } = [];
    public DateTimeOffset?[] NullableArray { get; set; } = [];
    public Dictionary<string, DateTimeOffset> Map { get; set; } = [];
    public Tuple<DateTimeOffset, DateTime> Tuple { get; set; } = null!;
    public DateTimeOffset[] NanosecondArray { get; set; } = [];
    public Dictionary<string, DateTimeOffset> NanosecondMap { get; set; } = [];
    public Tuple<DateTimeOffset, int> NanosecondTuple { get; set; } = null!;
}

public class DateTimeOffsetDbContext(string connectionString) : DbContext
{
    public DbSet<DateTimeOffsetEntity> Entities => Set<DateTimeOffsetEntity>();
    public DbSet<DateTimeOffsetColumnsEntity> Columns => Set<DateTimeOffsetColumnsEntity>();
    public DbSet<DateTimeOffsetCompositeEntity> Composites => Set<DateTimeOffsetCompositeEntity>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse(connectionString);

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<DateTimeOffsetEntity>().ToTable("dto_default");

        modelBuilder.Entity<DateTimeOffsetColumnsEntity>(e =>
        {
            e.ToTable("dto_columns");
            e.Property(x => x.Precision).HasPrecision(3);
            e.Property(x => x.Utc).HasColumnType("DateTime64(6, 'UTC')");
            e.Property(x => x.UtcSeconds).HasColumnType("DateTime('UTC')");
            e.Property(x => x.FixedZero).HasColumnType("DateTime64(7, 'Fixed/UTC+00:00:00')");
            e.Property(x => x.NoTimezone).HasColumnType("DateTime64(6)");
            e.Property(x => x.NoTimezoneSeconds).HasColumnType("DateTime");
            e.Property(x => x.NoPrecision).HasColumnType("DateTime64");
            e.Property(x => x.NoTimezoneNullable).HasColumnType("Nullable(DateTime64(6))");
            e.Property(x => x.Nanoseconds).HasColumnType("DateTime64(9, 'UTC')");
        });

        modelBuilder.Entity<DateTimeOffsetCompositeEntity>(e =>
        {
            e.ToTable("dto_composite");
            e.Property(x => x.Array).HasColumnType("Array(DateTime64(6))");
            e.Property(x => x.NullableArray).HasColumnType("Array(Nullable(DateTime64(6)))");
            e.Property(x => x.Map).HasColumnType("Map(String, DateTime64(6))");
            e.Property(x => x.Tuple).HasColumnType("Tuple(DateTime64(6), DateTime64(6))");
            e.Property(x => x.NanosecondArray).HasColumnType("Array(DateTime64(9, 'UTC'))");
            e.Property(x => x.NanosecondMap).HasColumnType("Map(String, DateTime64(9, 'UTC'))");
            e.Property(x => x.NanosecondTuple).HasColumnType("Tuple(DateTime64(9, 'UTC'), Int32)");
        });
    }
}

/// <summary>A context with one model for each test, so that a test can build a model that is not valid.</summary>
public class DateTimeOffsetModelDbContext(Action<ModelBuilder> configure) : DbContext
{
    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse("Host=localhost;Protocol=http").EnableServiceProviderCaching(false);

    protected override void OnModelCreating(ModelBuilder modelBuilder) => configure(modelBuilder);
}

public class DateTimeOffsetMappingFixture : IAsyncLifetime
{
    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        ConnectionString = await SharedContainer.GetConnectionStringAsync();
        using var ctx = new DateTimeOffsetDbContext(ConnectionString);
        await ctx.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => Task.CompletedTask;
}

public class DateTimeOffsetMappingTests(DateTimeOffsetMappingFixture fixture) : IClassFixture<DateTimeOffsetMappingFixture>
{
    private static long _nextId = 1000;

    // The same instant as 05:00:00.123 UTC.
    private static readonly DateTimeOffset Value =
        new DateTimeOffset(2026, 1, 15, 10, 0, 0, TimeSpan.FromHours(5)).AddMilliseconds(123);

    private DateTimeOffsetDbContext CreateContext(string? sessionTimezone = null)
        => new(sessionTimezone is null
            ? fixture.ConnectionString
            : $"{fixture.ConnectionString};set_session_timezone={sessionTimezone}");

    private static DateTimeOffset Truncate(DateTimeOffset value, long ticks)
        => new(value.UtcTicks - value.UtcTicks % ticks, TimeSpan.Zero);

    private async Task<bool> ServerIsAtLeastAsync(int major, int minor)
    {
        using var ctx = CreateContext();
        var version = await ctx.Database.SqlQueryRaw<string>("SELECT version() AS Value").SingleAsync();
        return Version.Parse(version.Split('-')[0]) >= new Version(major, minor);
    }

    // --- accepted column types ----------------------------------------------

    /// <summary>
    /// The value goes to the column and comes back as the same instant with the offset zero. A parameter
    /// and a constant for the same instant find the row. The result is the same for each
    /// <c>session_timezone</c>, also for a column without a timezone.
    /// </summary>
    [Theory]
    [MemberData(nameof(AcceptedColumns))]
    public async Task Accepted_column_writes_reads_and_filters(
        string property, string storeType, string parameterType, string literal, string? sessionTimezone)
    {
        var id = Interlocked.Increment(ref _nextId);
        using (var ctx = CreateContext(sessionTimezone))
        {
            ctx.Columns.Add(NewColumnsRow(id));
            await ctx.SaveChangesAsync();
        }

        using var readContext = CreateContext(sessionTimezone);
        var entityType = readContext.Model.FindEntityType(typeof(DateTimeOffsetColumnsEntity))!;
        var mapping = entityType.FindProperty(property)!.GetRelationalTypeMapping();
        Assert.IsType<ClickHouseDateTimeOffsetTypeMapping>(mapping);
        Assert.Equal(storeType, mapping.StoreType);
        Assert.Null(mapping.Converter);

        var row = await readContext.Columns.SingleAsync(e => e.Id == id);
        var read = (DateTimeOffset)entityType.FindProperty(property)!.PropertyInfo!.GetValue(row)!;
        Assert.Equal(Truncate(Value, mapping.Precision is null ? TimeSpan.TicksPerSecond : 1), read);
        Assert.Equal(TimeSpan.Zero, read.Offset);

        var value = Value;
        var byParameter = readContext.Columns
            .Where(e => e.Id == id && EF.Property<DateTimeOffset?>(e, property) == value);
        Assert.Contains($"{{value:{parameterType}}}", byParameter.ToQueryString());
        Assert.Equal(1, await byParameter.CountAsync());

        var byConstant = readContext.Columns
            .Where(e => e.Id == id && EF.Property<DateTimeOffset?>(e, property) == EF.Constant(value));
        Assert.Contains(literal, byConstant.ToQueryString());
        Assert.Equal(1, await byConstant.CountAsync());
    }

    public static TheoryData<string, string, string, string, string?> AcceptedColumns()
    {
        var data = new TheoryData<string, string, string, string, string?>();
        foreach (var sessionTimezone in new[] { null, "Asia/Tokyo" })
        {
            Add(nameof(DateTimeOffsetColumnsEntity.Default), "DateTime64(7, 'UTC')", "DateTime64(7, 'UTC')", "toDateTime64('2026-01-15 05:00:00.1230000', 7, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.Precision), "DateTime64(3, 'UTC')", "DateTime64(3, 'UTC')", "toDateTime64('2026-01-15 05:00:00.123', 3, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.Utc), "DateTime64(6, 'UTC')", "DateTime64(6, 'UTC')", "toDateTime64('2026-01-15 05:00:00.123000', 6, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.UtcSeconds), "DateTime('UTC')", "DateTime('UTC')", "toDateTime('2026-01-15 05:00:00', 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.FixedZero), "DateTime64(7, 'Fixed/UTC+00:00:00')", "DateTime64(7, 'UTC')", "toDateTime64('2026-01-15 05:00:00.1230000', 7, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.NoTimezone), "DateTime64(6)", "DateTime64(6, 'UTC')", "toDateTime64('2026-01-15 05:00:00.123000', 6, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.NoTimezoneSeconds), "DateTime", "DateTime('UTC')", "toDateTime('2026-01-15 05:00:00', 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.NoPrecision), "DateTime64", "DateTime64(3, 'UTC')", "toDateTime64('2026-01-15 05:00:00.123', 3, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.NoTimezoneNullable), "Nullable(DateTime64(6))", "Nullable(DateTime64(6, 'UTC'))", "toDateTime64('2026-01-15 05:00:00.123000', 6, 'UTC')");
            Add(nameof(DateTimeOffsetColumnsEntity.Nanoseconds), "DateTime64(9, 'UTC')", "DateTime64(9, 'UTC')", "toDateTime64('2026-01-15 05:00:00.1230000', 9, 'UTC')");

            void Add(string property, string storeType, string parameterType, string literal)
                => data.Add(property, storeType, parameterType, literal, sessionTimezone);
        }

        return data;
    }

    private static DateTimeOffsetColumnsEntity NewColumnsRow(long id) => new()
    {
        Id = id,
        Default = Value,
        Precision = Value,
        Utc = Value,
        UtcSeconds = Value,
        FixedZero = Value,
        NoTimezone = Value,
        NoTimezoneSeconds = Value,
        NoPrecision = Value,
        NoTimezoneNullable = Value,
        Nanoseconds = Value
    };

    [Fact]
    public async Task EnsureCreated_makes_datetime64_columns()
    {
        using var ctx = CreateContext();
        var types = await ctx.Database
            .SqlQueryRaw<string>("SELECT type AS Value FROM system.columns WHERE database = currentDatabase() AND table = 'dto_default' ORDER BY position")
            .ToListAsync();

        Assert.Equal(["Int64", "DateTime64(7, 'UTC')", "Nullable(DateTime64(7, 'UTC'))", "Float64"], types);
    }

    /// <summary>One parameter for the full collection, with the timezone in the element type.</summary>
    [Fact]
    public async Task Contains_over_a_captured_collection_matches_the_instant()
    {
        var id = Interlocked.Increment(ref _nextId);
        using var ctx = CreateContext("Asia/Tokyo");
        ctx.Columns.Add(NewColumnsRow(id));
        await ctx.SaveChangesAsync();

        var values = new[] { Value, Value.AddDays(1) };
        var query = ctx.Columns.Where(e => e.Id == id && values.Contains(e.NoTimezone));

        Assert.Contains("IN {values:Array(DateTime64(6, 'UTC'))}", query.ToQueryString());
        Assert.Equal(1, await query.CountAsync());
    }

    // --- values -------------------------------------------------------------

    [Fact]
    public async Task Default_column_keeps_each_tick_and_null()
    {
        var value = new DateTimeOffset(2026, 1, 15, 10, 0, 0, TimeSpan.FromHours(-7)).AddTicks(1234567);
        using (var ctx = CreateContext())
        {
            ctx.Entities.Add(new DateTimeOffsetEntity { Id = 1, Default = value, Nullable = value });
            ctx.Entities.Add(new DateTimeOffsetEntity { Id = 2, Default = value, Nullable = null });
            await ctx.SaveChangesAsync();
        }

        using var readContext = CreateContext();
        var rows = await readContext.Entities.Where(e => e.Id == 1 || e.Id == 2).OrderBy(e => e.Id).ToListAsync();

        Assert.Equal(value, rows[0].Default);
        Assert.Equal(value, rows[0].Nullable);
        Assert.Equal(TimeSpan.Zero, rows[0].Default.Offset);
        Assert.Null(rows[1].Nullable);
    }

    /// <summary>The query of issue #53: a range of dates, and an aggregate.</summary>
    [Fact]
    public async Task Range_filter_order_and_aggregate()
    {
        var first = new DateTimeOffset(2026, 1, 15, 0, 0, 0, TimeSpan.Zero);
        using var ctx = CreateContext();
        ctx.Entities.AddRange(
            new DateTimeOffsetEntity { Id = 12, Default = first, Value = 1.5 },
            new DateTimeOffsetEntity { Id = 11, Default = first.AddMonths(1), Value = 2.5 },
            new DateTimeOffsetEntity { Id = 10, Default = first.AddMonths(4), Value = 4.0 });
        await ctx.SaveChangesAsync();

        DateTimeOffset? startDate = first.AddDays(-14).ToOffset(TimeSpan.FromHours(3));
        DateTimeOffset? endDate = first.AddMonths(2);
        var query = ctx.Entities
            .Where(e => e.Id >= 10 && e.Id <= 12)
            .Where(e => e.Default >= startDate && e.Default < endDate);

        Assert.Equal(4.0, await query.SumAsync(e => e.Value));
        Assert.Equal(first.AddMonths(1), await query.MaxAsync(e => e.Default));
        Assert.Equal([12L, 11L], await query.OrderBy(e => e.Default).Select(e => e.Id).ToListAsync());
    }

    /// <summary>
    /// ClickHouse before 26.7 reads a date outside 1900 to 2299 in a query as the nearest end of that
    /// range, so a filter with the two values does not find a row that has one of them.
    /// </summary>
    [Fact]
    public async Task Min_and_max_values_round_trip_and_work_as_range_limits()
    {
        using var ctx = CreateContext();
        ctx.Entities.AddRange(
            new DateTimeOffsetEntity { Id = 40, Default = DateTimeOffset.MinValue },
            new DateTimeOffsetEntity { Id = 41, Default = DateTimeOffset.MaxValue },
            new DateTimeOffsetEntity { Id = 42, Default = Value });
        await ctx.SaveChangesAsync();

        var rows = ctx.Entities.AsNoTracking().Where(e => e.Id >= 40 && e.Id <= 42);
        Assert.Equal(
            [DateTimeOffset.MinValue, DateTimeOffset.MaxValue, Value],
            await rows.OrderBy(e => e.Id).Select(e => e.Default).ToListAsync());

        var (start, end) = (DateTimeOffset.MinValue, DateTimeOffset.MaxValue);
        Assert.Equal(
            await ServerIsAtLeastAsync(26, 7) ? 3 : 1,
            await rows.CountAsync(e => e.Default >= start && e.Default <= end));
    }

    // --- composites ---------------------------------------------------------

    [Fact]
    public async Task Composite_columns_without_a_timezone_write_read_and_filter()
    {
        var id = Interlocked.Increment(ref _nextId);
        var array = new[] { Value, Value.AddDays(1) };
        var nullableArray = new DateTimeOffset?[] { Value, null };
        var map = new Dictionary<string, DateTimeOffset> { ["a"] = Value };
        var tuple = Tuple.Create(Value, new DateTime(2026, 2, 1, 8, 0, 0));

        using (var ctx = CreateContext("Asia/Tokyo"))
        {
            ctx.Composites.Add(new DateTimeOffsetCompositeEntity
            {
                Id = id, Array = array, NullableArray = nullableArray, Map = map, Tuple = tuple, NanosecondTuple = Tuple.Create(Value, 1)
            });
            await ctx.SaveChangesAsync();
        }

        using var readContext = CreateContext("Asia/Tokyo");
        var row = await readContext.Composites.SingleAsync(e => e.Id == id);
        Assert.Equal(array, row.Array);
        Assert.Equal(nullableArray, row.NullableArray);
        Assert.Equal(map, row.Map);
        Assert.Equal(tuple, row.Tuple);
        Assert.All(row.Array, element => Assert.Equal(TimeSpan.Zero, element.Offset));

        await AssertFinds("{array:Array(DateTime64(6, 'UTC'))}", q => q.Where(e => e.Array == array));
        await AssertFinds("{nullableArray:Array(Nullable(DateTime64(6, 'UTC')))}", q => q.Where(e => e.NullableArray == nullableArray));
        await AssertFinds("{map:Map(String, DateTime64(6, 'UTC'))}", q => q.Where(e => e.Map == map));

        // The DateTime item keeps the type of the column.
        Assert.Contains(
            "{tuple:Tuple(DateTime64(6, 'UTC'), DateTime64(6))}",
            readContext.Composites.Where(e => e.Tuple == tuple).ToQueryString());

        async Task AssertFinds(string parameter, Func<IQueryable<DateTimeOffsetCompositeEntity>, IQueryable<DateTimeOffsetCompositeEntity>> filter)
        {
            var query = filter(readContext.Composites.Where(e => e.Id == id));
            Assert.Contains(parameter, query.ToQueryString());
            Assert.Equal(1, await query.CountAsync());
        }
    }

    // --- range of the store type --------------------------------------------

    /// <summary>
    /// Precision 9 ends at 2262-04-11 23:47:16.854775807, which is inside a second. The check is exact
    /// to the tick at both ends.
    /// </summary>
    [Theory]
    [InlineData(9, long.MinValue / 100, long.MaxValue / 100)]
    [InlineData(8, null, long.MaxValue / 10)]
    [InlineData(null, 0L, 4294967296L * TimeSpan.TicksPerSecond - 1)]
    public void Range_is_checked_to_the_tick(int? precision, long? firstTick, long lastTick)
    {
        var mapping = new ClickHouseDateTimeOffsetTypeMapping(precision is null ? "DateTime('UTC')" : $"DateTime64({precision}, 'UTC')", precision);
        var first = firstTick is { } tick ? DateTimeOffset.UnixEpoch.AddTicks(tick) : DateTimeOffset.MinValue;
        var last = DateTimeOffset.UnixEpoch.AddTicks(lastTick);

        Assert.NotNull(mapping.GenerateSqlLiteral(first));
        Assert.NotNull(mapping.GenerateSqlLiteral(last));

        var ex = Assert.Throws<InvalidOperationException>(() => mapping.GenerateSqlLiteral(last.AddTicks(1)));
        Assert.Contains($"is outside the range of the store type '{mapping.StoreType}'", ex.Message);
        if (firstTick is not null)
            Assert.Throws<InvalidOperationException>(() => mapping.GenerateSqlLiteral(first.AddTicks(-1)));
    }

    [Theory]
    [InlineData("DateTime32('UTC')", null, "DateTime('UTC')")]
    [InlineData("LowCardinality(Nullable(DateTime))", null, "Nullable(DateTime('UTC'))")]
    [InlineData("SimpleAggregateFunction(max, DateTime64(9, 'UTC'))", 9, "DateTime64(9, 'UTC')")]
    [InlineData("SimpleAggregateFunction(max, Nullable(DateTime))", null, "Nullable(DateTime('UTC'))")]
    public void Wrapped_store_type_and_alias_have_the_precision_of_the_value(
        string storeType, int? precision, string parameterType)
    {
        using var ctx = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetEntity>()
            .Property(e => e.Nullable).HasColumnType(storeType));
        var mapping = ctx.Model.FindEntityType(typeof(DateTimeOffsetEntity))!
            .FindProperty(nameof(DateTimeOffsetEntity.Nullable))!.GetRelationalTypeMapping();

        Assert.IsType<ClickHouseDateTimeOffsetTypeMapping>(mapping);
        Assert.Equal(storeType, mapping.StoreType);
        Assert.Equal(precision, mapping.Precision);

        var value = Value;
        Assert.Contains(
            $"{{value:{parameterType}}}",
            ctx.Set<DateTimeOffsetEntity>().Where(e => e.Nullable == value).ToQueryString());
    }

    /// <summary>A type without a time of day is not a mapping for <see cref="DateTimeOffset"/>.</summary>
    [Theory]
    [InlineData(typeof(DateTimeOffset[]), "Array(Date)")]
    [InlineData(typeof(Dictionary<string, DateTimeOffset>), "Map(String, Date32)")]
    public void Component_without_a_time_is_not_mapped(Type clrType, string storeType)
    {
        using var ctx = CreateContext();
        var mapping = ctx.GetService<IRelationalTypeMappingSource>().FindMapping(clrType, storeType);

        Assert.NotEqual(clrType, mapping?.ClrType);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(7)]
    public void Precision_7_and_less_hold_all_values(int precision)
    {
        var mapping = new ClickHouseDateTimeOffsetTypeMapping(precision);

        Assert.StartsWith("toDateTime64('0001-01-01 00:00:00", mapping.GenerateSqlLiteral(DateTimeOffset.MinValue));
        Assert.StartsWith("toDateTime64('9999-12-31 23:59:59", mapping.GenerateSqlLiteral(DateTimeOffset.MaxValue));
    }

    [Theory]
    [InlineData(nameof(DateTimeOffsetColumnsEntity.Nanoseconds))]
    [InlineData(nameof(DateTimeOffsetColumnsEntity.UtcSeconds))]
    public async Task Write_refuses_a_value_outside_the_range(string property)
    {
        using var ctx = CreateContext();
        var row = NewColumnsRow(9001);
        ctx.Columns.Add(row).Property(property).CurrentValue = DateTimeOffset.MaxValue;

        var saveChanges = await Assert.ThrowsAsync<InvalidOperationException>(() => ctx.SaveChangesAsync());
        Assert.Contains($"for the column '{property}'", saveChanges.Message);

        var bulkInsert = await Assert.ThrowsAsync<InvalidOperationException>(() => ctx.BulkInsertAsync([row]));
        Assert.Equal(saveChanges.Message, bulkInsert.Message);
    }

    [Theory]
    [InlineData(nameof(DateTimeOffsetCompositeEntity.NanosecondArray))]
    [InlineData(nameof(DateTimeOffsetCompositeEntity.NanosecondMap))]
    [InlineData(nameof(DateTimeOffsetCompositeEntity.NanosecondTuple))]
    [InlineData(null)]
    public async Task SaveChanges_checks_the_range_inside_a_composite(string? outOfRange)
    {
        var id = Interlocked.Increment(ref _nextId);
        var last = DateTimeOffset.UnixEpoch.AddTicks(long.MaxValue / 100);
        DateTimeOffset ValueOf(string property) => property == outOfRange ? last.AddTicks(1) : last;

        using var ctx = CreateContext();
        ctx.Composites.Add(new DateTimeOffsetCompositeEntity
        {
            Id = id,
            Tuple = Tuple.Create(Value, new DateTime(2026, 1, 1)),
            NanosecondArray = [Value, ValueOf(nameof(DateTimeOffsetCompositeEntity.NanosecondArray))],
            NanosecondMap = new() { ["a"] = ValueOf(nameof(DateTimeOffsetCompositeEntity.NanosecondMap)) },
            NanosecondTuple = Tuple.Create(ValueOf(nameof(DateTimeOffsetCompositeEntity.NanosecondTuple)), 1)
        });

        if (outOfRange is not null)
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ctx.SaveChangesAsync());
            Assert.Contains($"for the column '{outOfRange}'", ex.Message);
            return;
        }

        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        var row = await ctx.Composites.SingleAsync(e => e.Id == id);
        Assert.Equal([Value, last], row.NanosecondArray);
        Assert.Equal(last, row.NanosecondMap["a"]);
        Assert.Equal(last, row.NanosecondTuple.Item1);
    }

    /// <summary>
    /// EF Core gives <c>default(DateTimeOffset)</c>, year 1, as the default value of a new required column.
    /// </summary>
    [Theory]
    [InlineData("DateTime64(7, 'UTC')", " DEFAULT toDateTime64('0001-01-01 00:00:00.0000000', 7, 'UTC')")]
    [InlineData("DateTime64(9, 'UTC')", "")]
    [InlineData("DateTime('UTC')", "")]
    public void Migration_adds_a_required_column(string columnType, string expectedDefault)
    {
        using var ctx = new DateTimeOffsetModelDbContext(_ => { });
        var operation = new AddColumnOperation
        {
            Table = "events", Name = "At", ClrType = typeof(DateTimeOffset), ColumnType = columnType, DefaultValue = default(DateTimeOffset)
        };

        var command = Assert.Single(ctx.GetService<IMigrationsSqlGenerator>().Generate([operation]));

        Assert.Equal($"ALTER TABLE `events` ADD COLUMN `At` {columnType}{expectedDefault};", command.CommandText.Trim());
    }

    // --- refused timezones --------------------------------------------------

    [Theory]
    [InlineData("DateTime64(6, 'Asia/Tokyo')", "Asia/Tokyo")]
    [InlineData("DateTime64(6, 'Europe/London')", "Europe/London")]
    [InlineData("DateTime('America/New_York')", "America/New_York")]
    [InlineData("DateTime32('Asia/Tokyo')", "Asia/Tokyo")]
    [InlineData("DateTime64(7, 'Fixed/UTC+05:30:00')", "Fixed/UTC+05:30:00")]
    [InlineData("DateTime64(7, 'Fixed/UTC-00:15:00')", "Fixed/UTC-00:15:00")]
    [InlineData("DateTime64(3, 'Etc/UTC')", "Etc/UTC")]
    [InlineData("DateTime64(3, 'GMT')", "GMT")]
    [InlineData("datetime64(6,'Asia/Tokyo')", "Asia/Tokyo")]
    [InlineData("Nullable(DateTime64(6, 'Asia/Tokyo'))", "Asia/Tokyo")]
    [InlineData("LowCardinality(DateTime('Asia/Tokyo'))", "Asia/Tokyo")]
    public void Other_timezone_is_refused_when_the_model_is_built(string columnType, string timezone)
    {
        using var ctx = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetEntity>()
            .Property(e => e.Default).HasColumnType(columnType));

        var ex = Assert.Throws<InvalidOperationException>(() => ctx.Model);

        Assert.Equal(
            $"The property 'DateTimeOffsetEntity.Default' contains a DateTimeOffset, but its column type '{columnType}' has "
            + $"the timezone '{timezone}'. The provider supports DateTimeOffset only in a column with the timezone 'UTC' or "
            + "without a timezone. Change the timezone of the column to 'UTC', or map the property as DateTime.",
            ex.Message);
    }

    [Theory]
    [InlineData(typeof(DateTimeOffset[]), "Array(DateTime64(6, 'Asia/Tokyo'))")]
    [InlineData(typeof(List<DateTimeOffset?>), "Array(Nullable(DateTime64(6, 'Asia/Tokyo')))")]
    [InlineData(typeof(DateTimeOffset[][]), "Array(Array(DateTime64(6, 'Asia/Tokyo')))")]
    [InlineData(typeof(Dictionary<DateTimeOffset, string>), "Map(DateTime('Asia/Tokyo'), String)")]
    [InlineData(typeof(Dictionary<string, DateTimeOffset>), "Map(String, DateTime64(6, 'Asia/Tokyo'))")]
    [InlineData(typeof(Tuple<DateTimeOffset, DateTimeOffset>), "Tuple(DateTime64(6, 'UTC'), DateTime64(6, 'Asia/Tokyo'))")]
    [InlineData(typeof((int, DateTimeOffset?)), "Tuple(Int32, Nullable(DateTime64(6, 'Asia/Tokyo')))")]
    [InlineData(typeof((DateTimeOffset, int)[]), "Array(Tuple(at DateTime64(6, 'Asia/Tokyo'), n Int32))")]
    [InlineData(typeof(IDictionary<string, DateTimeOffset>), "Map(String, DateTime64(6, 'Asia/Tokyo'))")]
    [InlineData(typeof(IReadOnlyDictionary<string, DateTimeOffset>), "Map(String, DateTime64(6, 'Asia/Tokyo'))")]
    [InlineData(typeof(Dictionary<string, Tuple<int, DateTimeOffset[]>>), "Map(String, Tuple(Int32, Array(DateTime64(6, 'Asia/Tokyo'))))")]
    public void Other_timezone_is_refused_inside_a_composite(Type clrType, string columnType)
    {
        using var ctx = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetEntity>()
            .Property(clrType, "Composite").HasColumnType(columnType));

        var ex = Assert.Throws<InvalidOperationException>(() => ctx.Model);

        Assert.Contains("'DateTimeOffsetEntity.Composite'", ex.Message);
        Assert.Contains("has the timezone 'Asia/Tokyo'", ex.Message);
    }

    [Fact]
    public void Other_timezone_is_refused_in_an_element_type_and_in_a_complex_type()
    {
        using var elementContext = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetCompositeEntity>()
            .PrimitiveCollection(e => e.Array).ElementType().HasStoreType("DateTime64(6, 'Asia/Tokyo')"));
        using var complexContext = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetComplexEntity>()
            .ComplexProperty(e => e.Period).Property(p => p.Start).HasColumnType("DateTime64(6, 'Asia/Tokyo')"));

        Assert.Contains("'DateTimeOffsetCompositeEntity.Array'", Assert.Throws<InvalidOperationException>(() => elementContext.Model).Message);
        Assert.Contains("DateTimeOffsetPeriod.Start'", Assert.Throws<InvalidOperationException>(() => complexContext.Model).Message);
    }

    /// <summary>The rule is for <see cref="DateTimeOffset"/> only.</summary>
    [Fact]
    public void DateTime_keeps_all_timezones()
    {
        using var ctx = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetCompositeEntity>(e =>
        {
            e.Property<DateTime>("Scalar").HasColumnType("DateTime64(6, 'Asia/Tokyo')");
            e.Property<DateTime[]>("Elements").HasColumnType("Array(DateTime64(6, 'Asia/Tokyo'))");
            e.Property(x => x.Tuple).HasColumnType("Tuple(DateTime64(6, 'UTC'), DateTime64(6, 'Asia/Tokyo'))");
        }));

        Assert.NotNull(ctx.Model.FindEntityType(typeof(DateTimeOffsetCompositeEntity)));
    }

    // --- the String column of version 0.3.1 ---------------------------------

    [Fact]
    public void HasConversion_string_gives_a_string_column()
    {
        using var ctx = new DateTimeOffsetModelDbContext(b => b.Entity<DateTimeOffsetEntity>()
            .Property(e => e.Default).HasConversion<string>());

        var mapping = ctx.Model.FindEntityType(typeof(DateTimeOffsetEntity))!
            .FindProperty(nameof(DateTimeOffsetEntity.Default))!.GetRelationalTypeMapping();

        Assert.Equal("String", mapping.StoreType);
        Assert.Equal(typeof(DateTimeOffset), mapping.ClrType);
        Assert.NotNull(mapping.Converter);
    }
}

public class DateTimeOffsetComplexEntity
{
    public long Id { get; set; }
    public DateTimeOffsetPeriod Period { get; set; } = new();
}

public class DateTimeOffsetPeriod
{
    public DateTimeOffset Start { get; set; }
}
