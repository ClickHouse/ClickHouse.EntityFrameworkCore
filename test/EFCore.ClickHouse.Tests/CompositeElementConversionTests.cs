using System.Linq.Expressions;
using ClickHouse.EntityFrameworkCore.Extensions;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Xunit;

namespace EFCore.ClickHouse.Tests;

public enum CompositeColour
{
    Red,
    Green,
    Blue
}

/// <summary>The driver gives <see cref="DateTime"/> for the date and time components.</summary>
public class CompositeElementEntity
{
    public long Id { get; set; }
    public DateTimeOffset[] Offsets { get; set; } = [];
    public DateOnly[] Dates { get; set; } = [];
    public List<DateTimeOffset> OffsetList { get; set; } = [];
    public IList<DateOnly> DateInterfaceList { get; set; } = new List<DateOnly>();
    public DateTimeOffset[][] NestedOffsets { get; set; } = [];
    public Dictionary<string, DateTimeOffset> OffsetsByName { get; set; } = [];
    public Dictionary<DateOnly, string> NamesByDate { get; set; } = [];
    public Tuple<DateTimeOffset, string> OffsetTuple { get; set; } = null!;
    public (DateTimeOffset? When, int Count) OffsetValueTuple { get; set; }
    public int[] Ints { get; set; } = [];
}

/// <summary>Components with a value converter, and components without a conversion.</summary>
public class ConvertedCompositeEntity
{
    public long Id { get; set; }
    public CompositeColour[] Colours { get; set; } = [];
    public Tuple<CompositeColour, int> ColourTuple { get; set; } = null!;
    public Dictionary<string, CompositeColour> ColourByName { get; set; } = [];
    public List<CompositeColour> ColourNumbers { get; set; } = [];
    public Dictionary<string, List<int>> Buckets { get; set; } = [];
    public List<List<int>> Nested { get; set; } = [];
    public string[] Tags { get; set; } = [];

    public string[][] Names { get; set; } = [];
    public Dictionary<string, double> Ratios { get; set; } = [];
    public Tuple<string, double> Pair { get; set; } = null!;
}

public class CompositeElementDbContext(string connectionString) : DbContext
{
    public DbSet<CompositeElementEntity> Entities => Set<CompositeElementEntity>();
    public DbSet<ConvertedCompositeEntity> ConvertedEntities => Set<ConvertedCompositeEntity>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse(connectionString);

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        const string colour = "Enum8('Red' = 1, 'Green' = 2, 'Blue' = 3)";

        modelBuilder.Entity<CompositeElementEntity>().ToTable("composite_elements");
        modelBuilder.Entity<ConvertedCompositeEntity>(e =>
        {
            e.ToTable("converted_composites");
            e.Property(x => x.Colours).HasColumnType($"Array({colour})");
            e.Property(x => x.ColourTuple).HasColumnType($"Tuple({colour}, Int32)");
            e.Property(x => x.ColourByName).HasColumnType($"Map(String, {colour})");
            e.Property(x => x.ColourNumbers).HasColumnType("Array(Int32)");
            // A converter that changes the value and keeps the CLR type.
            e.PrimitiveCollection(x => x.Tags)
                .ElementType(el => el.HasConversion(new ValueConverter<string, string>(v => v + "?", v => v + "!")));
        });
    }
}

public class CompositeElementConversionFixture : IAsyncLifetime
{
    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        ConnectionString = await SharedContainer.GetConnectionStringAsync();
        using var ctx = new CompositeElementDbContext(ConnectionString);
        await ctx.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => Task.CompletedTask;
}

/// <summary>
/// The provider applies the conversions of each component of an <c>Array</c>, <c>Map</c> or
/// <c>Tuple</c>.
/// </summary>
public class CompositeElementConversionTests(CompositeElementConversionFixture fixture)
    : IClassFixture<CompositeElementConversionFixture>
{
    private static readonly DateTimeOffset Instant = new(2026, 1, 15, 5, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Date_and_time_components_round_trip()
    {
        var expected = new CompositeElementEntity
        {
            Id = 1,
            Offsets = [Instant, Instant.AddDays(1)],
            Dates = [new DateOnly(2026, 1, 15), new DateOnly(2026, 2, 20)],
            OffsetList = [Instant, Instant.AddHours(3)],
            DateInterfaceList = [new DateOnly(2026, 4, 1)],
            NestedOffsets = [[Instant], [Instant.AddDays(2), Instant.AddDays(3)]],
            OffsetsByName = new() { ["start"] = Instant, ["end"] = Instant.AddDays(5) },
            NamesByDate = new() { [new DateOnly(2026, 3, 1)] = "march" },
            OffsetTuple = Tuple.Create(Instant, "reference"),
            OffsetValueTuple = (null, 42),
            Ints = [1, 2, 3]
        };
        var empty = new CompositeElementEntity { Id = 2, OffsetTuple = Tuple.Create(Instant, ""), OffsetValueTuple = (Instant, 0) };

        using (var writeContext = new CompositeElementDbContext(fixture.ConnectionString))
        {
            writeContext.Entities.AddRange(expected, empty);
            await writeContext.SaveChangesAsync();
        }

        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        var row = await ctx.Entities.SingleAsync(e => e.Id == 1);
        Assert.Equal(expected.Offsets, row.Offsets);
        Assert.Equal(expected.Dates, row.Dates);
        Assert.Equal(expected.OffsetList, row.OffsetList);
        Assert.Equal(expected.DateInterfaceList, row.DateInterfaceList);
        Assert.Equal(expected.NestedOffsets, row.NestedOffsets);
        Assert.Equal(expected.OffsetsByName, row.OffsetsByName);
        Assert.Equal(expected.NamesByDate, row.NamesByDate);
        Assert.Equal(expected.OffsetTuple, row.OffsetTuple);
        Assert.Equal(expected.OffsetValueTuple, row.OffsetValueTuple);
        Assert.Equal(expected.Ints, row.Ints);

        var emptyRow = await ctx.Entities.SingleAsync(e => e.Id == 2);
        Assert.Empty(emptyRow.Offsets);
        Assert.Empty(emptyRow.NestedOffsets);
        Assert.Empty(emptyRow.OffsetsByName);
        Assert.Equal(empty.OffsetValueTuple, emptyRow.OffsetValueTuple);

        // A projection of one column does not make an entity.
        Assert.Equal(expected.Dates, await ctx.Entities.Where(e => e.Id == 1).Select(e => e.Dates).SingleAsync());
        Assert.Equal(expected.OffsetTuple, await ctx.Entities.Where(e => e.Id == 1).Select(e => e.OffsetTuple).SingleAsync());
    }

    /// <summary>
    /// The number of each enum label in the column is not the number of the enum member, so a write without
    /// the value converter stores a different label.
    /// </summary>
    [Fact]
    public async Task Components_with_a_value_converter_are_converted_on_write_and_read()
    {
        ConvertedCompositeEntity NewRow(long id) => new()
        {
            Id = id,
            Colours = [CompositeColour.Red, CompositeColour.Blue],
            ColourTuple = Tuple.Create(CompositeColour.Blue, 7),
            ColourByName = new() { ["primary"] = CompositeColour.Green },
            ColourNumbers = [CompositeColour.Red, CompositeColour.Blue],
            Buckets = new() { ["low"] = [1, 2], ["high"] = [9] },
            Nested = [[1, 2], [3]],
            Tags = ["a", "b"],
            Names = [["x"], []],
            Ratios = new() { ["k"] = 1.5 },
            Pair = Tuple.Create("p", 2.5)
        };

        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        ctx.ConvertedEntities.Add(NewRow(1));
        await ctx.SaveChangesAsync();
        await ctx.BulkInsertAsync([NewRow(2)]);
        ctx.ChangeTracker.Clear();

        var stored = await ctx.Database
            .SqlQueryRaw<string>("SELECT toString((Colours, ColourTuple, ColourByName, ColourNumbers, Tags)) AS Value FROM converted_composites ORDER BY Id")
            .ToListAsync();
        const string expected = "(['Red','Blue'],('Blue',7),{'primary':'Green'},[0,2],['a?','b?'])";
        Assert.Equal([expected, expected], stored);

        var rows = await ctx.ConvertedEntities.OrderBy(e => e.Id).ToListAsync();
        Assert.Equal(2, rows.Count);
        Assert.All(rows, row =>
        {
            var written = NewRow(row.Id);
            Assert.Equal(written.Colours, row.Colours);
            Assert.Equal(written.ColourTuple, row.ColourTuple);
            Assert.Equal(written.ColourByName, row.ColourByName);
            Assert.Equal(written.ColourNumbers, row.ColourNumbers);
            Assert.Equal(written.Buckets, row.Buckets);
            Assert.Equal(written.Nested, row.Nested);
            Assert.Equal(["a?!", "b?!"], row.Tags);
            Assert.Equal(written.Names, row.Names);
            Assert.Equal(written.Ratios, row.Ratios);
            Assert.Equal(written.Pair, row.Pair);
        });

        var blue = CompositeColour.Blue;
        Assert.Equal(2, await ctx.ConvertedEntities.CountAsync(e => e.ColourNumbers.Contains(blue) && e.Colours.Contains(blue)));
        Assert.Equal(0, await ctx.ConvertedEntities.CountAsync(e => e.ColourNumbers.Contains(CompositeColour.Green)));
    }

    [Theory]
    [InlineData(nameof(ConvertedCompositeEntity.Names))]
    [InlineData(nameof(ConvertedCompositeEntity.Ratios))]
    [InlineData(nameof(ConvertedCompositeEntity.Pair))]
    public void Components_without_a_conversion_are_read_with_one_cast(string propertyName)
    {
        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        var mapping = ctx.Model.FindEntityType(typeof(ConvertedCompositeEntity))!
            .FindProperty(propertyName)!.GetRelationalTypeMapping();

        var read = mapping.CustomizeDataReaderExpression(Expression.Parameter(typeof(object), "value"));

        Assert.Equal(ExpressionType.Convert, read.NodeType);
    }

    /// <summary>
    /// A value that already has the CLR type of the mapping is used as it is, but not when a component
    /// has a value converter.
    /// </summary>
    [Fact]
    public void Value_with_the_target_type_is_kept_when_no_component_has_a_converter()
    {
        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        var source = ctx.GetService<IRelationalTypeMappingSource>();
        var text = source.FindMapping(typeof(string))!;
        var converted = (RelationalTypeMapping)text.WithComposedConverter(
            new ValueConverter<string, string>(v => v, v => v + "!"));

        var ints = new[] { new[] { 1, 2 }, new[] { 3 } };
        Assert.Same(ints, Read(source.FindMapping(typeof(int[][]))!, ints));

        Assert.Equal(new[] { "a!" }, Read(new ClickHouseArrayTypeMapping(converted), new[] { "a" }));
        Assert.Equal(
            new Dictionary<string, string> { ["k"] = "a!" },
            Read(new ClickHouseMapTypeMapping(text, converted), new Dictionary<string, string> { ["k"] = "a" }));
        Assert.Equal(
            Tuple.Create("a", "b!"),
            Read(new ClickHouseTupleTypeMapping([text, converted], useValueTuple: false), Tuple.Create("a", "b")));
    }

    /// <summary>The runtime accepts <c>uint[]</c> as <c>int[]</c>, but the values are not the same.</summary>
    [Fact]
    public void Elements_of_a_different_integer_type_are_converted()
    {
        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        var mapping = ctx.GetService<IRelationalTypeMappingSource>().FindMapping(typeof(int[]), "Array(UInt32)")!;

        Assert.Equal(new[] { 1, 2 }, Assert.IsType<int[]>(Read(mapping, new uint[] { 1, 2 })));
        Assert.Throws<OverflowException>(() => Read(mapping, new[] { uint.MaxValue }));
    }

    /// <summary>A NULL is not the default value of the component type.</summary>
    [Fact]
    public void Null_for_a_component_that_is_not_nullable_throws()
    {
        using var ctx = new CompositeElementDbContext(fixture.ConnectionString);
        var source = ctx.GetService<IRelationalTypeMappingSource>();

        Assert.Throws<InvalidCastException>(() => Read(source.FindMapping(typeof(int[]))!, new int?[] { 1, null }));
        Assert.Throws<InvalidCastException>(() => Read(
            source.FindMapping(typeof(Dictionary<string, DateOnly>))!,
            new Dictionary<string, DateTime?> { ["k"] = null }));
    }

    private static object Read(RelationalTypeMapping mapping, object driverValue)
    {
        var parameter = Expression.Parameter(typeof(object), "value");
        var body = Expression.Convert(mapping.CustomizeDataReaderExpression(parameter), typeof(object));
        return Expression.Lambda<Func<object, object>>(body, parameter).Compile()(driverValue);
    }
}
