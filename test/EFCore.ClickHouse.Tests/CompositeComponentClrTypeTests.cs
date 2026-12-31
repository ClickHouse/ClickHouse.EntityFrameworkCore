using ClickHouse.EntityFrameworkCore.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EFCore.ClickHouse.Tests;

public enum ComponentColour
{
    Red = 0,
    Green = 1
}

/// <summary>Composite columns with an explicit store type that can have more than one CLR type.</summary>
public class ComponentClrTypeEntity
{
    public long Id { get; set; }
    public ComponentColour?[] Colours { get; set; } = [];
    public DateTime[] Timestamps { get; set; } = [];
    public Dictionary<string, DateTime> TimestampsByName { get; set; } = [];
    public (DateTime, DateOnly) TimestampTuple { get; set; }
    public DateOnly?[] Spaced { get; set; } = [];
    public ComponentColour?[] Labelled { get; set; } = [];
    public (ComponentColour, int) LabelledTuple { get; set; }
}

public class ComponentClrTypeDbContext(string connectionString) : DbContext
{
    // ClickHouse accepts \' and '' for a quote inside a label, and writes \'.
    private const string LabelledEnum = @"Enum8('Red' = 0, 'Green' = 1, 'it\'s (old' = 2, 'it''s, new)' = 3)";

    public DbSet<ComponentClrTypeEntity> Entities => Set<ComponentClrTypeEntity>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse(connectionString);

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<ComponentClrTypeEntity>(e =>
        {
            e.ToTable("component_clr_types");
            e.Property(x => x.Colours).HasColumnType("Array(Nullable(Enum8('Red' = 0, 'Green' = 1)))");
            e.Property(x => x.Timestamps).HasColumnType("Array(Date32)");
            e.Property(x => x.TimestampsByName).HasColumnType("Map(String, Date32)");
            e.Property(x => x.TimestampTuple).HasColumnType("Tuple(Date32, Date32)");
            e.Property(x => x.Spaced).HasColumnType("Array( Nullable ( Date32 ) )");
            e.Property(x => x.Labelled).HasColumnType($"Array(Nullable({LabelledEnum}))");
            e.Property(x => x.LabelledTuple).HasColumnType($"Tuple({LabelledEnum}, Int32)");
        });
}

/// <summary>A component has the CLR type that the model has for it, not the default of its store type.</summary>
public class CompositeComponentClrTypeTests
{
    [Fact]
    public async Task Components_have_the_clr_type_of_the_model()
    {
        var connectionString = await SharedContainer.GetConnectionStringAsync();
        using var ctx = new ComponentClrTypeDbContext(connectionString);

        foreach (var property in ctx.Model.FindEntityType(typeof(ComponentClrTypeEntity))!.GetProperties())
            Assert.Equal(property.ClrType, property.GetRelationalTypeMapping().ClrType);

        // The test inserts the row with SQL, because SaveChanges does not apply value converters (#54).
        await ctx.Database.EnsureCreatedAsync();
        await ctx.Database.ExecuteSqlRawAsync(
            """
            INSERT INTO component_clr_types
                (Id, Colours, Timestamps, TimestampsByName, TimestampTuple, Spaced, Labelled, LabelledTuple)
            SELECT 1, ['Red', NULL], ['2026-01-15'], map('a', '2026-01-16'), ('2026-01-17', '2026-01-18'),
                ['2026-02-01', NULL], ['Green', NULL], ('Green', 5)
            """);

        var row = await ctx.Entities.SingleAsync();

        Assert.Equal([ComponentColour.Red, null], row.Colours);
        Assert.Equal([new DateTime(2026, 1, 15)], row.Timestamps);
        Assert.Equal(new DateTime(2026, 1, 16), row.TimestampsByName["a"]);
        Assert.Equal((new DateTime(2026, 1, 17), new DateOnly(2026, 1, 18)), row.TimestampTuple);
        Assert.Equal([new DateOnly(2026, 2, 1), null], row.Spaced);
        Assert.Equal([ComponentColour.Green, null], row.Labelled);
        Assert.Equal((ComponentColour.Green, 5), row.LabelledTuple);
    }
}
