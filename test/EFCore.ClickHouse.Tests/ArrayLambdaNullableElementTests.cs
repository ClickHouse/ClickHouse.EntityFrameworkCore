using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EFCore.ClickHouse.Tests;

public class ArrayLambdaNullsEntity
{
    public long Id { get; set; }
    public string[] Tags { get; set; } = [];
    public string?[] NTags { get; set; } = [];
    public string?[] LcNTags { get; set; } = [];
    public int[] Ints { get; set; } = [];
    public int?[] NInts { get; set; } = [];
    public List<int?> NIntList { get; set; } = [];
    public int?[] DupNInts { get; set; } = [];
    public int[][] Matrix { get; set; } = [];
    public int?[] LcNInts { get; set; } = [];
}

public class ArrayLambdaNullsDbContext : DbContext
{
    public DbSet<ArrayLambdaNullsEntity> Entities => Set<ArrayLambdaNullsEntity>();

    private readonly string _connectionString;

    public ArrayLambdaNullsDbContext(string connectionString) => _connectionString = connectionString;

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        => optionsBuilder.UseClickHouse(_connectionString);

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ArrayLambdaNullsEntity>(entity =>
        {
            entity.ToTable("array_lambda_nulls");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.Tags).HasColumnName("tags").HasColumnType("Array(String)");
            entity.Property(e => e.NTags).HasColumnName("ntags").HasColumnType("Array(Nullable(String))");
            entity.Property(e => e.LcNTags).HasColumnName("lc_ntags").HasColumnType("Array(LowCardinality(Nullable(String)))");
            entity.Property(e => e.Ints).HasColumnName("ints").HasColumnType("Array(Int32)");
            entity.Property(e => e.NInts).HasColumnName("nints").HasColumnType("Array(Nullable(Int32))");
            entity.Property(e => e.NIntList).HasColumnName("nint_list").HasColumnType("Array(Nullable(Int32))");
            entity.Property(e => e.DupNInts).HasColumnName("dup_nints").HasColumnType("Array(Nullable(Int32))");
            entity.Property(e => e.Matrix).HasColumnName("matrix").HasColumnType("Array(Array(Int32))");
            entity.Property(e => e.LcNInts).HasColumnName("lc_nints").HasColumnType("Array(LowCardinality(Nullable(Int32)))");
        });
    }
}

public class ArrayLambdaNullsFixture : IAsyncLifetime
{
    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        ConnectionString = await SharedContainer.GetConnectionStringAsync();

        using var connection = new global::ClickHouse.Driver.ADO.ClickHouseConnection(ConnectionString);
        await connection.OpenAsync();

        using var command = connection.CreateCommand();
        command.CommandText = """
            CREATE TABLE array_lambda_nulls (
                id Int64,
                tags Array(String),
                ntags Array(Nullable(String)),
                lc_ntags Array(LowCardinality(Nullable(String))),
                ints Array(Int32),
                nints Array(Nullable(Int32)),
                nint_list Array(Nullable(Int32)),
                dup_nints Array(Nullable(Int32)),
                matrix Array(Array(Int32)),
                lc_nints Array(LowCardinality(Nullable(Int32)))
            ) ENGINE = MergeTree()
            ORDER BY id
            SETTINGS allow_suspicious_low_cardinality_types = 1
            """;
        await command.ExecuteNonQueryAsync();

        // Row 1 and row 4 have NULL elements. Row 3 has empty arrays. dup_nints has duplicate values and
        // duplicate NULLs, so that the tests can check the order of Distinct and OrderBy.
        command.CommandText = """
            INSERT INTO array_lambda_nulls VALUES
            (1, ['a', 'b'], ['a', NULL], ['a', NULL], [1, 2], [1, NULL], [1, NULL], [NULL, 3, 1, NULL, 3, 2], [[1], [2, 3]],    [1, NULL]),
            (2, ['zzz'],    ['zzz'],     ['zzz'],     [2],    [2],       [2],       [2, 2],                   [[4]],            [2]),
            (3, [],         [],          [],          [],     [],        [],        [],                       [],               []),
            (4, ['b'],      [NULL],      [NULL],      [3],    [NULL],    [NULL],    [NULL, NULL],             [[]],             [NULL]),
            (5, ['b', 'c'], ['b', 'c'],  ['b', 'c'],  [1, 3], [1, 3],    [1, 3],    [3, 1, 3, NULL, 1],       [[5, 6], [5, 6]], [1, 3])
            """;
        await command.ExecuteNonQueryAsync();
    }

    public Task DisposeAsync() => Task.CompletedTask;
}

/// <summary>
/// The lambda parameter of an array lambda (<c>arrayExists</c>, <c>arrayCount</c>, <c>arrayMap</c>,
/// <c>arraySort</c>) over an <c>Array(Nullable(T))</c> column can be NULL, and <c>Distinct()</c> and
/// <c>OrderBy</c> must handle a NULL element as .NET does. Each test runs the same expression on the
/// server and with LINQ to Objects on the materialized rows, and the two results must be the same.
/// </summary>
public class ArrayLambdaNullableElementTests : IClassFixture<ArrayLambdaNullsFixture>
{
    private readonly ArrayLambdaNullsFixture _fixture;

    public ArrayLambdaNullableElementTests(ArrayLambdaNullsFixture fixture)
    {
        _fixture = fixture;
    }

    // ─── Any(predicate) → arrayExists ───────────────────────────────

    [Fact]
    public async Task Any_CollectionContains_WithNull_MatchesNullElements()
    {
        var names = new[] { "zzz", null };

        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Any(t => names.Contains(t)), [1, 2, 4]);

        // The element can be NULL, so the provider uses the EF Core expansion, which adds the IS NULL term
        // for the null in the collection.
        Assert.Contains(
            "arrayExists(p -> p IS NULL OR (p = {names1:Nullable(String)} AND p IS NOT NULL), `a`.`ntags`)",
            sql);
    }

    [Fact]
    public async Task Any_CollectionContains_WithNull_LowCardinalityNullable_MatchesNullElements()
    {
        var names = new[] { "zzz", null };

        var sql = await AssertSameRowsAsDotNet(e => e.LcNTags.Any(t => names.Contains(t)), [1, 2, 4]);

        Assert.Contains(
            "arrayExists(p -> p IS NULL OR (p = {names1:LowCardinality(Nullable(String))} AND p IS NOT NULL), `a`.`lc_ntags`)",
            sql);
    }

    [Fact]
    public async Task Any_CollectionContains_WithoutNull_DoesNotMatchNullElements()
    {
        var names = new[] { "zzz" };

        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Any(t => names.Contains(t)), [2]);

        Assert.Contains("arrayExists(p -> p = {names1:Nullable(String)} AND p IS NOT NULL, `a`.`ntags`)", sql);
    }

    [Fact]
    public async Task Any_CollectionContains_NonNullableElements_UsesArrayParameter()
    {
        var names = new[] { "zzz", null };

        var sql = await AssertSameRowsAsDotNet(e => e.Tags.Any(t => names.Contains(t)), [2]);

        // An element of Array(String) is never NULL: the collection goes as one array parameter and the
        // null in the collection is removed.
        Assert.Contains("arrayExists(p -> p IN {names:Array(String)}, `a`.`tags`)", sql);
        Assert.DoesNotContain("IS NULL", sql);
    }

    [Fact]
    public async Task Any_EqualsNullOrOtherTest_MatchesNullElements()
    {
        // EF Core translates Any(t => t == null) alone to has(arr, NULL), without a lambda.
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Any(t => t == null || t.StartsWith("zz")), [1, 2, 4]);

        Assert.Contains("arrayExists(p -> p IS NULL OR ", sql);
    }

    [Fact]
    public async Task Any_NotEqualsValue_MatchesNullElements()
    {
        // In .NET, null != "a" is true.
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Any(t => t != "a"), [1, 2, 4, 5]);

        Assert.Contains("arrayExists(p -> p <> 'a' OR p IS NULL, `a`.`ntags`)", sql);
    }

    [Fact]
    public async Task Any_NotEqualsValue_NullableValueType_MatchesNullElements()
    {
        // In .NET, (int?)null != 1 is true.
        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Any(n => n != 1), [1, 2, 4, 5]);

        Assert.Contains("arrayExists(p -> p <> 1 OR p IS NULL, `a`.`nints`)", sql);
    }

    [Fact]
    public async Task Any_GreaterThan_NullableValueType_DoesNotMatchNullElements()
    {
        // In .NET, (int?)null > 1 is false. EF Core writes the nullable comparison as a CASE that gives 0
        // for a NULL element.
        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Any(n => n > 1), [2, 5]);

        Assert.Contains("WHEN p > 1 THEN 1", sql);
    }

    [Fact]
    public async Task Any_NonNullableElements_HasNoNullTerms()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.Tags.Any(t => t != "a"), [1, 2, 4, 5]);

        Assert.Contains("arrayExists(p -> p <> 'a', `a`.`tags`)", sql);
        Assert.DoesNotContain("NULL", sql);
    }

    [Fact]
    public async Task Any_NonNullableValueTypeElements_HasNoNullTerms()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.Ints.Any(n => n != 1), [1, 2, 4, 5]);

        Assert.Contains("arrayExists(p -> p <> 1, `a`.`ints`)", sql);
        Assert.DoesNotContain("NULL", sql);
    }

    [Fact]
    public async Task Any_IsNullOrEmpty_MatchesNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Any(t => string.IsNullOrEmpty(t)), [1, 4]);

        Assert.Contains("p IS NULL", sql);
    }

    [Fact]
    public async Task Any_AfterSkip_KeepsElementNullability()
    {
        // arraySlice keeps the element mapping of the source array. Row 1 ['a', NULL] → [NULL].
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Skip(1).Any(t => t != "c"), [1]);

        Assert.Contains("arrayExists(p -> p <> 'c' OR p IS NULL, arraySlice(`a`.`ntags`, ", sql);
    }

    // ─── Count(predicate) → arrayCount ──────────────────────────────

    [Fact]
    public async Task Count_NotEqualsNull_CountsOnlyNonNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Count(t => t != null) == 1, [1, 2]);

        Assert.Contains("arrayCount(p -> p IS NOT NULL, `a`.`ntags`)", sql);
    }

    [Fact]
    public async Task Count_EqualsNull_LowCardinalityNullable_CountsNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.LcNTags.Count(t => t == null) >= 1, [1, 4]);

        Assert.Contains("arrayCount(p -> p IS NULL, `a`.`lc_ntags`)", sql);
    }

    [Fact]
    public async Task Count_EqualsNull_ListOfNullableValueType_CountsNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NIntList.Count(n => n == null) == 1, [1, 4]);

        Assert.Contains("arrayCount(p -> p IS NULL, `a`.`nint_list`)", sql);
    }

    [Fact]
    public async Task LongCount_NotEqualsValue_CountsNullElements()
    {
        // Row 1 [1, NULL] and row 5 [1, 3]: two elements that are not 2.
        var sql = await AssertSameRowsAsDotNet(e => e.NInts.LongCount(n => n != 2) == 2L, [1, 5]);

        Assert.Contains("arrayCount(p -> p <> 2 OR p IS NULL, `a`.`nints`)", sql);
    }

    [Fact]
    public async Task Count_EqualsNull_InProjection()
    {
        await using var ctx = new ArrayLambdaNullsDbContext(_fixture.ConnectionString);

        var rows = await ctx.Entities.AsNoTracking().OrderBy(e => e.Id).ToListAsync();
        var expected = rows.Select(e => e.NTags.Count(t => t == null)).ToList();

        var query = ctx.Entities.OrderBy(e => e.Id).Select(e => e.NTags.Count(t => t == null));
        Assert.Contains("arrayCount(p -> p IS NULL, `a`.`ntags`)", query.ToQueryString());

        var actual = await query.ToListAsync();

        Assert.Equal([1, 0, 0, 1, 0], expected);
        Assert.Equal(expected, actual);
    }

    // ─── Select(lambda).Contains(value) → has(arrayMap(...), value) ─

    [Fact]
    public async Task Select_Coalesce_Contains_MatchesNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Select(t => t ?? "none").Contains("none"), [1, 4]);

        Assert.Contains("has(arrayMap(p -> COALESCE(p, 'none'), `a`.`ntags`), 'none')", sql);
    }

    [Fact]
    public async Task Select_EqualsNull_Contains_MatchesNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Select(t => t == null).Contains(true), [1, 4]);

        Assert.Contains("has(arrayMap(p -> p IS NULL, `a`.`ntags`), 1)", sql);
    }

    [Fact]
    public async Task Select_Coalesce_NullableValueType_Contains_MatchesNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Select(n => n ?? 0).Contains(0), [1, 4]);

        Assert.Contains("has(arrayMap(p -> COALESCE(p, 0), `a`.`nints`), 0)", sql);
    }

    [Fact]
    public async Task Select_Concat_Contains_MatchesNullElements()
    {
        // In .NET, null + "x" is "x".
        await AssertSameRowsAsDotNet(e => e.NTags.Select(t => t + "x").Contains("x"), [1, 4]);
    }

    // ─── OrderBy(key) → arraySort(lambda, arr) ──────────────────────

    [Fact]
    public async Task OrderBy_CoalesceKey_SortsNullElementsByTheKey()
    {
        await using var ctx = new ArrayLambdaNullsDbContext(_fixture.ConnectionString);

        // The key of a NULL element is -100, so NULL sorts first. ClickHouse sorts a NULL key last, so
        // the COALESCE must stay in the key.
        var rows = await ctx.Entities.AsNoTracking().OrderBy(e => e.Id).ToListAsync();
        var expected = rows.Select(e => e.NInts.OrderBy(n => n ?? -100).FirstOrDefault()).ToList();

        var query = ctx.Entities.OrderBy(e => e.Id).Select(e => e.NInts.OrderBy(n => n ?? -100).FirstOrDefault());
        Assert.Contains("arraySort(p -> COALESCE(p, -100), `a`.`nints`)", query.ToQueryString());

        var actual = await query.ToListAsync();

        Assert.Equal([null, 2, null, null, 1], expected);
        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task OrderBy_Identity_PutsNullFirst()
    {
        // ClickHouse arraySort puts NULL last. .NET OrderBy puts null first. arrayReverseSort puts NULL last,
        // so the reversed result has NULL first.
        var sql = await AssertSameValuesAsDotNet(e => e.NInts.OrderBy(n => n).FirstOrDefault(), [null, 2, null, null, 1]);

        Assert.Contains("arrayReverse(arrayReverseSort(`a`.`nints`))", sql);
    }

    [Fact]
    public async Task OrderBy_Identity_String_PutsNullFirst()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.NTags.OrderBy(t => t).FirstOrDefault(), [null, "zzz", null, null, "b"]);

        Assert.Contains("arrayReverse(arrayReverseSort(`a`.`ntags`))", sql);
    }

    [Fact]
    public async Task OrderBy_Identity_LowCardinalityNullable_PutsNullFirst()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.LcNTags.OrderBy(t => t).FirstOrDefault(), [null, "zzz", null, null, "b"]);

        Assert.Contains("arrayReverse(arrayReverseSort(`a`.`lc_ntags`))", sql);
    }

    [Fact]
    public async Task OrderBy_Identity_ListOfNullableValueType_PutsNullFirst()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.NIntList.OrderBy(n => n).FirstOrDefault(), [null, 2, null, null, 1]);

        Assert.Contains("arrayReverse(arrayReverseSort(`a`.`nint_list`))", sql);
    }

    [Fact]
    public async Task OrderBy_NullableKey_PutsNullKeyFirst()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.NInts.OrderBy(n => n * 1).FirstOrDefault(), [null, 2, null, null, 1]);

        // EF Core writes (p * 1) IS NOT NULL as p IS NOT NULL.
        Assert.Contains("arraySort(p -> tuple(p IS NOT NULL, p * 1), `a`.`nints`)", sql);
    }

    [Fact]
    public async Task OrderBy_NullableKey_NonNullableElements_PutsNullKeyFirst()
    {
        // The key type is int?, so the key can be NULL also when the element cannot. Row 1 [1, 2] has the
        // keys [null, 2], so 1 comes first.
        var sql = await AssertSameValuesAsDotNet(
            e => e.Ints.OrderBy(n => n > 1 ? (int?)n : null).FirstOrDefault(),
            [1, 2, 0, 3, 1]);

        Assert.Contains("arraySort(p -> tuple(CASE", sql);
        Assert.Contains(" IS NOT NULL, CASE", sql);
    }

    [Theory]
    [InlineData(0, new int[] { -1, 2, -1, -1, -1 })]
    [InlineData(1, new int[] { -1, 2, -1, -1, 1 })]
    [InlineData(2, new int[] { 1, -1, -1, -1, 1 })]
    [InlineData(5, new int[] { 3, -1, -1, -1, -1 })]
    public async Task OrderBy_Identity_SortsAllNullsFirst(int index, int[] expected)
    {
        // Sorted: row 1 [NULL, NULL, 1, 2, 3, 3], row 2 [2, 2], row 4 [NULL, NULL], row 5 [NULL, 1, 1, 3, 3].
        // -1 is null in the expected values.
        var sql = await AssertSameValuesAsDotNet(
            e => e.DupNInts.OrderBy(n => n).ElementAtOrDefault(index),
            NullForMinusOne(expected));

        Assert.Contains("arrayReverse(arrayReverseSort(`a`.`dup_nints`))", sql);
    }

    [Fact]
    public async Task OrderByDescending_Identity_PutsNullLast()
    {
        // ClickHouse arrayReverseSort puts NULL last, as .NET OrderByDescending does, so the SQL has no key.
        var sql = await AssertSameValuesAsDotNet(e => e.DupNInts.OrderByDescending(n => n).LastOrDefault(), [null, 2, null, null, null]);

        Assert.Contains("arrayReverseSort(`a`.`dup_nints`)", sql);
    }

    [Fact]
    public async Task OrderByDescending_NullableKey_PutsNullKeyLast()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.DupNInts.OrderByDescending(n => n * 1).LastOrDefault(), [null, 2, null, null, null]);

        Assert.Contains("arrayReverseSort(p -> p * 1, `a`.`dup_nints`)", sql);
    }

    [Fact]
    public async Task OrderBy_NonNullableElements_HasNoNullKey()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.Ints.OrderBy(n => n).FirstOrDefault(), [1, 2, 0, 3, 1]);
        Assert.Contains("arraySort(`a`.`ints`)", sql);

        // An empty Array(String) gives '' on the server and null in .NET, so this test uses a predicate. The
        // key type string can hold null, so the translator adds the key that sorts NULL first, and the
        // nullability processor removes it because upperUTF8(p) is not NULL for an Array(String) element.
        sql = await AssertSameRowsAsDotNet(e => e.Tags.OrderBy(t => t.ToUpper()).FirstOrDefault() == "b", [4, 5]);
        Assert.Contains("arraySort(p -> upperUTF8(p), `a`.`tags`)", sql);
        Assert.DoesNotContain("tuple(", sql);
    }

    [Fact]
    public async Task OrderBy_CoalesceStringKey_HasNoNullKey()
    {
        // The key is never NULL, so the nullability processor removes the key that sorts NULL first.
        var sql = await AssertSameValuesAsDotNet(e => e.NTags.OrderBy(t => t ?? "zz").FirstOrDefault(), ["a", "zzz", null, null, "b"]);

        Assert.Contains("arraySort(p -> COALESCE(p, 'zz'), `a`.`ntags`)", sql);
    }

    [Fact]
    public async Task OrderBy_NullableStringKey_PutsNullKeyFirst()
    {
        var sql = await AssertSameValuesAsDotNet(
            e => e.NTags.OrderBy(t => t == null ? null : t.ToUpper()).FirstOrDefault(),
            [null, "zzz", null, null, "b"]);

        Assert.Contains("arraySort(p -> tuple(", sql);
        Assert.Contains(" IS NOT NULL, ", sql);
    }

    [Fact]
    public async Task OrderBy_NullStringKey_NonNullableElements_PutsNullKeyFirst()
    {
        // Row 1 ['a', 'b'] has the keys ['a', null], so 'b' comes first. An empty Array(String) gives '' on the
        // server and null in .NET, so this test uses a predicate.
        var sql = await AssertSameRowsAsDotNet(e => e.Tags.OrderBy(t => t == "b" ? null : t).FirstOrDefault() == "b", [1, 4, 5]);

        Assert.Contains("arraySort(p -> tuple(", sql);
    }

    // ─── Distinct() → arrayDistinct(arr) ────────────────────────────

    [Fact]
    public async Task Distinct_Count_KeepsOneNullElement()
    {
        // ClickHouse arrayDistinct removes NULL elements. .NET Distinct keeps one null.
        var sql = await AssertSameValuesAsDotNet(e => e.NTags.Distinct().Count(), [2, 1, 0, 1, 2]);

        Assert.Contains(
            "length(arrayMap(x -> tupleElement(x, 1), arrayDistinct(arrayMap(x -> tuple(x), `a`.`ntags`))))",
            sql);
    }

    [Fact]
    public async Task Distinct_CountNull_CountsOneNull()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.DupNInts.Distinct().Count(n => n == null), [1, 0, 0, 1, 1]);

        Assert.Contains(
            "arrayCount(e -> e IS NULL, arrayMap(x -> tupleElement(x, 1), arrayDistinct(arrayMap(x -> tuple(x), `a`.`dup_nints`))))",
            sql);
    }

    [Fact]
    public async Task Distinct_LowCardinalityNullable_KeepsOneNullElement()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.LcNTags.Distinct().Count(t => t == null), [1, 0, 0, 1, 0]);

        Assert.Contains("arrayDistinct(arrayMap(x -> tuple(x), `a`.`lc_ntags`))", sql);
    }

    [Fact]
    public async Task Distinct_ListOfNullableValueType_KeepsOneNullElement()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.NIntList.Distinct().Count(), [2, 1, 0, 1, 2]);

        Assert.Contains("arrayDistinct(arrayMap(x -> tuple(x), `a`.`nint_list`))", sql);
    }

    [Theory]
    [InlineData(0, new int[] { -1, 2, -1, -1, 3 })]
    [InlineData(1, new int[] { 3, -1, -1, -1, 1 })]
    [InlineData(2, new int[] { 1, -1, -1, -1, -1 })]
    [InlineData(3, new int[] { 2, -1, -1, -1, -1 })]
    public async Task Distinct_KeepsOrderOfFirstOccurrence(int index, int[] expected)
    {
        // Distinct: row 1 [NULL, 3, 1, 2], row 2 [2], row 4 [NULL], row 5 [3, 1, NULL]. -1 is null in the
        // expected values.
        var sql = await AssertSameValuesAsDotNet(
            e => e.DupNInts.Distinct().ElementAtOrDefault(index),
            NullForMinusOne(expected));

        Assert.Contains("arrayDistinct(arrayMap(x -> tuple(x), `a`.`dup_nints`))", sql);
    }

    [Fact]
    public async Task Distinct_ThenOrderBy_PutsNullFirst()
    {
        // Row 1 [NULL, 1, 2, 3], row 5 [NULL, 1, 3].
        var sql = await AssertSameValuesAsDotNet(
            e => e.DupNInts.Distinct().OrderBy(n => n).ElementAtOrDefault(1),
            [1, null, null, null, 1]);

        Assert.Contains(
            "arrayReverse(arrayReverseSort(arrayMap(x -> tupleElement(x, 1), arrayDistinct(arrayMap(x -> tuple(x), `a`.`dup_nints`)))))",
            sql);
    }

    [Fact]
    public async Task OrderBy_ThenDistinct_KeepsOneNull()
    {
        // Row 1 [NULL, 1, 2, 3], row 5 [NULL, 1, 3].
        var sql = await AssertSameValuesAsDotNet(
            e => e.DupNInts.OrderBy(n => n).Distinct().ElementAtOrDefault(1),
            [1, null, null, null, 1]);

        Assert.Contains("arrayDistinct(arrayMap(x -> tuple(x), arrayReverse(arrayReverseSort(`a`.`dup_nints`))))", sql);
    }

    [Fact]
    public async Task Distinct_ContainsNull_MatchesNullElements()
    {
        var sql = await AssertSameRowsAsDotNet(e => e.NTags.Distinct().Contains(null), [1, 4]);

        Assert.Contains("has(arrayMap(x -> tupleElement(x, 1), arrayDistinct(", sql);
    }

    [Fact]
    public async Task Distinct_NonNullableElements_UsesArrayDistinct()
    {
        var sql = await AssertSameValuesAsDotNet(e => e.Ints.Distinct().Count(), [2, 1, 0, 1, 2]);

        Assert.Contains("length(arrayDistinct(`a`.`ints`))", sql);
        Assert.DoesNotContain("tuple", sql);
    }

    // ─── Nested arrays ──────────────────────────────────────────────

    [Fact]
    public async Task Any_NestedArrayEqualsNull_FailsInEfCorePreprocessing()
    {
        // EF Core QueryOptimizingExpressionVisitor rewrites Any(r => r == null) to Contains(null) before the
        // provider gets the query. The C# compiler gives the null the type object for an int[] element, and
        // the rewrite throws. An element of Array(Array(Int32)) is never NULL, so the predicate is always
        // false. If EF Core accepts the query, change this test to compare the rows with .NET.
        await using var ctx = new ArrayLambdaNullsDbContext(_fixture.ConnectionString);

        var exception = Assert.Throws<ArgumentException>(
            () => ctx.Entities.Where(e => e.Matrix.Any(r => r == null)).ToQueryString());
        Assert.Contains("Contains", exception.Message);
    }

    // ─── FirstOrDefault() → arrayElement(arr, 1) ────────────────────

    [Fact]
    public async Task FirstOrDefault_LowCardinalityNullable_EqualsNull_MatchesNullAndEmpty()
    {
        // Row 3 is empty: arrayElement gives the default of the element type, which is NULL for a
        // Nullable element. Row 4 starts with NULL.
        var sql = await AssertSameRowsAsDotNet(e => e.LcNTags.FirstOrDefault() == null, [3, 4]);

        Assert.Contains("arrayElement(`a`.`lc_ntags`, 1) IS NULL", sql);
    }

    // ─── Captured values on Nullable value-type elements ────────────
    //
    // A captured value that is compared with an element gets the store type of the element as its
    // parameter type. ClickHouse refuses Nullable(Nullable(T)) and Nullable(LowCardinality(Nullable(T))).

    [Fact]
    public async Task Count_EqualsCapturedValue_NullableValueType()
    {
        int? one = 1;

        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Count(n => n == one) == 1, [1, 5]);

        Assert.Contains("{one:Nullable(Int32)}", sql);
    }

    [Fact]
    public async Task Count_EqualsCapturedValue_ListOfNullableValueType()
    {
        int? one = 1;

        var sql = await AssertSameRowsAsDotNet(e => e.NIntList.Count(n => n == one) == 1, [1, 5]);

        Assert.Contains("{one:Nullable(Int32)}", sql);
    }

    [Fact]
    public async Task Count_EqualsCapturedValue_LowCardinalityNullableValueType()
    {
        int? one = 1;

        var sql = await AssertSameRowsAsDotNet(e => e.LcNInts.Count(n => n == one) == 1, [1, 5]);

        Assert.Contains("{one:LowCardinality(Nullable(Int32))}", sql);
    }

    [Fact]
    public async Task Count_EqualsCapturedNull_NullableValueType_CountsNullElements()
    {
        int? none = null;

        await AssertSameRowsAsDotNet(e => e.NInts.Count(n => n == none) == 1, [1, 4]);
    }

    [Fact]
    public async Task Any_CapturedCollectionContains_NullableValueType()
    {
        int?[] ids = [2, 3];

        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Any(n => ids.Contains(n)), [2, 5]);

        Assert.Contains(":Nullable(Int32)}", sql);
    }

    [Fact]
    public async Task Any_CapturedCollectionContains_WithNull_NullableValueType_MatchesNullElements()
    {
        int?[] ids = [2, null];

        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Any(n => ids.Contains(n)), [1, 2, 4]);

        Assert.Contains(":Nullable(Int32)}", sql);
    }

    [Fact]
    public async Task Any_CapturedCollectionContains_LowCardinalityNullableValueType()
    {
        int?[] ids = [2, 3];

        var sql = await AssertSameRowsAsDotNet(e => e.LcNInts.Any(n => ids.Contains(n)), [2, 5]);

        Assert.Contains(":LowCardinality(Nullable(Int32))}", sql);
    }

    [Fact]
    public async Task Select_Add_Contains_CapturedValue_NullableValueType()
    {
        // Row 1 [1, NULL] → [2, NULL]. Row 5 [1, 3] → [2, 4].
        int? two = 2;

        var sql = await AssertSameRowsAsDotNet(e => e.NInts.Select(n => n + 1).Contains(two), [1, 5]);

        Assert.Contains("{two:Nullable(Int32)}", sql);
    }

    [Fact]
    public async Task Contains_CapturedValue_NullableValueType()
    {
        int? one = 1;

        await AssertSameRowsAsDotNet(e => e.NInts.Contains(one), [1, 5]);
    }

    [Fact]
    public async Task FirstOrDefault_EqualsCapturedValue_NullableValueType()
    {
        int? one = 1;

        await AssertSameRowsAsDotNet(e => e.NInts.FirstOrDefault() == one, [1, 5]);
    }

    // ─── helpers ────────────────────────────────────────────────────

    private static int?[] NullForMinusOne(int[] values)
        => values.Select(v => v == -1 ? (int?)null : v).ToArray();

    /// <summary>
    /// Runs <paramref name="selector"/> on the server and with LINQ to Objects on all rows in id order, and
    /// makes sure that both give <paramref name="expected"/>. Returns the SQL of the server query. Assert
    /// the SQL in the test: EF Core can run a projection that it cannot translate on the client.
    /// </summary>
    private async Task<string> AssertSameValuesAsDotNet<T>(
        Expression<Func<ArrayLambdaNullsEntity, T>> selector,
        T[] expected)
    {
        await using var ctx = new ArrayLambdaNullsDbContext(_fixture.ConnectionString);

        var rows = await ctx.Entities.AsNoTracking().OrderBy(e => e.Id).ToListAsync();
        var dotNetValues = rows.AsQueryable().Select(selector).ToList();
        Assert.Equal(expected, dotNetValues);

        var query = ctx.Entities.OrderBy(e => e.Id).Select(selector);
        var sql = query.ToQueryString();
        var serverValues = await query.ToListAsync();
        Assert.True(
            expected.SequenceEqual(serverValues),
            $"Expected [{string.Join(", ", expected)}], got [{string.Join(", ", serverValues)}].\n{sql}");

        return sql;
    }


    /// <summary>
    /// Runs <paramref name="predicate"/> on the server and with LINQ to Objects on all rows, and makes
    /// sure that both give <paramref name="expectedIds"/>. Returns the SQL of the server query.
    /// </summary>
    private async Task<string> AssertSameRowsAsDotNet(
        Expression<Func<ArrayLambdaNullsEntity, bool>> predicate,
        long[] expectedIds)
    {
        await using var ctx = new ArrayLambdaNullsDbContext(_fixture.ConnectionString);

        var rows = await ctx.Entities.AsNoTracking().OrderBy(e => e.Id).ToListAsync();
        var dotNetIds = rows.AsQueryable().Where(predicate).Select(e => e.Id).ToList();
        Assert.Equal(expectedIds, dotNetIds);

        var query = ctx.Entities.Where(predicate);
        var sql = query.ToQueryString();
        var serverIds = await query.OrderBy(e => e.Id).Select(e => e.Id).ToListAsync();
        Assert.True(expectedIds.SequenceEqual(serverIds), $"Expected [{string.Join(", ", expectedIds)}], got [{string.Join(", ", serverIds)}].\n{sql}");

        return sql;
    }
}
