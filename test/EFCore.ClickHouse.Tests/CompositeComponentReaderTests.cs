#pragma warning disable EF9100

using System.Linq.Expressions;
using ClickHouse.EntityFrameworkCore.Extensions;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.Internal;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Xunit;

namespace EFCore.ClickHouse.Tests;

/// <summary>
/// Mapping-only coverage for composite component readers. These tests do not need ClickHouse.
/// </summary>
public class CompositeComponentReaderTests
{
    private static readonly DateTimeOffset Instant = new(2026, 1, 15, 5, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// Array/Map readers return the component CLR type; Tuple readers box to <see cref="object"/>.
    /// EF Core's lifted-constant optimizer compares lambda parameters by name, so those two readers
    /// must not share a parameter name or the generated precompiled source lifts a conversion call
    /// out of the lambda.
    /// </summary>
    [Fact]
    public void Typed_and_boxed_component_readers_use_different_parameter_names()
    {
        using var ctx = new CompositeElementDbContext("Host=localhost;Database=unused");
        var arrayMapping = ctx.Model
            .FindEntityType(typeof(CompositeElementEntity))!
            .FindProperty(nameof(CompositeElementEntity.Offsets))!
            .GetRelationalTypeMapping();
        var tupleMapping = (ClickHouseTupleTypeMapping)ctx.Model
            .FindEntityType(typeof(CompositeElementEntity))!
            .FindProperty(nameof(CompositeElementEntity.OffsetValueTuple))!
            .GetRelationalTypeMapping();

        var arrayReader = UnwrapReaderLambda(
            ((MethodCallExpression)arrayMapping.CustomizeDataReaderExpression(
                Expression.Parameter(typeof(object), "v"))).Arguments[1]);
        var tupleReaders = (NewArrayExpression)UnwrapResolverBody(
            (LiftableConstantExpression)((MethodCallExpression)tupleMapping.CustomizeDataReaderExpression(
                Expression.Parameter(typeof(object), "v"))).Arguments[1]);
        var tupleReader = (LambdaExpression)tupleReaders.Expressions[0];

        Assert.NotEqual(arrayReader.Parameters[0].Name, tupleReader.Parameters[0].Name);
    }

    /// <summary>
    /// The runtime materializer must keep using the compiled reader. A per-row delegate allocation
    /// would show up as tens of extra bytes on every composite value.
    /// </summary>
    [Fact]
    public void Composite_materialization_does_not_allocate_a_reader_delegate_per_row()
    {
        using var ctx = new CompositeElementDbContext("Host=localhost;Database=unused");
        var mapping = ctx.Model
            .FindEntityType(typeof(CompositeElementEntity))!
            .FindProperty(nameof(CompositeElementEntity.Offsets))!
            .GetRelationalTypeMapping();

        var driverValue = new[] { Instant.UtcDateTime, Instant.UtcDateTime.AddDays(1) };
        var parameter = Expression.Parameter(typeof(object), "value");
        var body = new InlineLiftables().Visit(mapping.CustomizeDataReaderExpression(parameter));
        var reader = Expression.Lambda<Func<object, DateTimeOffset[]>>(
            Expression.Convert(body, typeof(DateTimeOffset[])), parameter).Compile();

        for (var i = 0; i < 50; i++)
            reader(driverValue);

        const int iterations = 1000;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < iterations; i++)
            reader(driverValue);
        var allocatedPerCall = (GC.GetAllocatedBytesForCurrentThread() - before) / iterations;

        // The result array and two DateTimeOffset values fit well below this. A new
        // Func<object, DateTimeOffset> on every call would push it over.
        Assert.True(
            allocatedPerCall < 256,
            $"Materializing a converting array allocated {allocatedPerCall} bytes per call.");
    }

    [Fact]
    public void A_runtime_query_can_still_read_a_capturing_component_converter()
    {
        using var ctx = new CapturingElementConverterDbContext("Host=localhost;Database=unused");
        var mapping = ctx.Model
            .FindEntityType(typeof(CapturingElementConverterEntity))!
            .FindProperty(nameof(CapturingElementConverterEntity.Tags))!
            .GetRelationalTypeMapping();

        var read = mapping.CustomizeDataReaderExpression(Expression.Parameter(typeof(object), "v"));

        Assert.IsAssignableFrom<MethodCallExpression>(read);
        Assert.Contains("capturing_elements", ctx.Entities.ToQueryString());
    }

    [Fact]
    public void Precompiling_a_query_with_a_capturing_component_converter_fails_with_a_clear_diagnostic()
    {
        using var ctx = new CapturingElementConverterDbContext("Host=localhost;Database=unused");
        var compiler = ctx.GetService<IQueryCompiler>();
        var query = ((IQueryable<CapturingElementConverterEntity>)ctx.Entities).Expression;

        var exception = Assert.ThrowsAny<Exception>(() =>
            compiler.PrecompileQuery<IAsyncEnumerable<CapturingElementConverterEntity>>(query, async: true));

        Assert.Contains("captures runtime state", exception.ToString());
        Assert.Contains("ValueConverter", exception.ToString());
    }

    private static LambdaExpression UnwrapReaderLambda(Expression expression)
        => (LambdaExpression)UnwrapResolverBody((LiftableConstantExpression)expression);

    private static Expression UnwrapResolverBody(LiftableConstantExpression lifted)
    {
        var body = lifted.ResolverExpression.Body;
        return body is UnaryExpression { NodeType: ExpressionType.Convert } box && box.Type == typeof(object)
            ? box.Operand
            : body;
    }

    public class CapturingElementConverterEntity
    {
        public long Id { get; set; }
        public string[] Tags { get; set; } = [];
    }

    public class CapturingElementConverterDbContext : DbContext
    {
        private readonly string _connectionString;

        public CapturingElementConverterDbContext(string connectionString) => _connectionString = connectionString;

        public DbSet<CapturingElementConverterEntity> Entities => Set<CapturingElementConverterEntity>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
            => optionsBuilder.UseClickHouse(_connectionString);

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            var suffix = Environment.GetEnvironmentVariable("CLICKHOUSE_TEST_SUFFIX") ?? "!";
            modelBuilder.Entity<CapturingElementConverterEntity>(e =>
            {
                e.ToTable("capturing_elements");
                e.HasKey(x => x.Id);
                e.PrimitiveCollection(x => x.Tags)
                    .ElementType(el => el.HasConversion(
                        new ValueConverter<string, string>(v => v, v => v + suffix)));
            });
        }
    }

    private sealed class InlineLiftables : ExpressionVisitor
    {
        protected override Expression VisitExtension(Expression node)
            => node is LiftableConstantExpression lifted
                ? lifted.OriginalExpression
                : base.VisitExtension(node);
    }
}
