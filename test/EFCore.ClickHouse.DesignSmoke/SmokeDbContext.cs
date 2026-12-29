using ClickHouse.EntityFrameworkCore.Extensions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace EFCore.ClickHouse.DesignSmoke;

public class SmokeDbContext : DbContext
{
    public SmokeDbContext(DbContextOptions<SmokeDbContext> options) : base(options) { }

    public DbSet<SensorReading> SensorReadings => Set<SensorReading>();
    public DbSet<AuditLog> AuditLogs => Set<AuditLog>();
    public DbSet<CompositeEvent> CompositeEvents => Set<CompositeEvent>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<SensorReading>(b =>
        {
            b.HasKey(e => e.Id);
            b.Property(e => e.Temperature).HasCodec("Delta, ZSTD");
            b.Property(e => e.Timestamp)
                .HasColumnComment("Reading timestamp");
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

        modelBuilder.Entity<AuditLog>(b =>
        {
            b.HasKey(e => e.Id);
            b.ToTable("audit_logs", t => t.HasMemoryEngine());
        });

        modelBuilder.Entity<CompositeEvent>(b =>
        {
            b.HasKey(e => e.Id);
            b.Property(e => e.Timestamps).HasColumnType("Array(DateTime64(7, 'UTC'))");
            b.Property(e => e.Dates).HasColumnType("Array(Date32)");
            b.Property(e => e.NullableTimestamps).HasColumnType("Array(Nullable(DateTime64(7, 'UTC')))");
            b.Property(e => e.ByName).HasColumnType("Map(String, DateTime64(7, 'UTC'))");
            b.Property(e => e.Pair).HasColumnType("Tuple(DateTime64(7, 'UTC'), Int32)");
            b.Property(e => e.NestedTimestamps).HasColumnType("Array(Array(DateTime64(7, 'UTC')))");
            b.Property(e => e.Colours).HasColumnType("Array(Enum8('Red' = 1, 'Green' = 2, 'Blue' = 3))");
            b.ToTable("composite_events", t => t.HasMemoryEngine());
        });
    }
}

public class SensorReading
{
    public long Id { get; set; }
    public string SensorId { get; set; } = string.Empty;
    public DateTime Timestamp { get; set; }
    public short Temperature { get; set; }
    public ulong Version { get; set; }
}

public class AuditLog
{
    public long Id { get; set; }
    public string Message { get; set; } = string.Empty;
}

public enum SmokeColour
{
    Red,
    Green,
    Blue
}

/// <summary>
/// Composite shapes whose component readers have to be quoted into precompiled query source:
/// <see cref="DateTimeOffset"/>, <see cref="DateOnly"/>, nullable elements, maps, tuples, nested
/// arrays, and a converter-bearing enum component. Array and tuple readers for the same
/// <see cref="DateTimeOffset"/> component appear together so EF's lifted-constant optimizer cannot
/// extract a conversion call that still closes over a lambda parameter.
/// </summary>
public class CompositeEvent
{
    public long Id { get; set; }
    public DateTimeOffset[] Timestamps { get; set; } = [];
    public DateOnly[] Dates { get; set; } = [];
    public DateTimeOffset?[] NullableTimestamps { get; set; } = [];
    public Dictionary<string, DateTimeOffset> ByName { get; set; } = new();
    public (DateTimeOffset When, int Count) Pair { get; set; }
    public DateTimeOffset[][] NestedTimestamps { get; set; } = [];
    public SmokeColour[] Colours { get; set; } = [];
}

public class SmokeDbContextFactory : IDesignTimeDbContextFactory<SmokeDbContext>
{
    public SmokeDbContext CreateDbContext(string[] args)
    {
        var connectionString = Environment.GetEnvironmentVariable("CLICKHOUSE_CONNECTION_STRING")
            ?? "Host=localhost;Database=smoke_test";
        var optionsBuilder = new DbContextOptionsBuilder<SmokeDbContext>();
        optionsBuilder.UseClickHouse(connectionString);
        return new SmokeDbContext(optionsBuilder.Options);
    }
}
