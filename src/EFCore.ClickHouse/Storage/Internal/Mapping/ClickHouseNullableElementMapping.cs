using System.Linq.Expressions;
using System.Reflection;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

/// <summary>
/// Wraps a value-type scalar mapping and reports <c>Nullable&lt;T&gt;</c> as its
/// <see cref="RelationalTypeMapping.ClrType"/> — used by composite resolvers (Array, Tuple,
/// Map, Variant) that build their CLR type from the component element CLR types.
/// </summary>
/// <remarks>
/// <para>
/// EF Core scalar columns carry per-property nullability on <see cref="Microsoft.EntityFrameworkCore.Metadata.IProperty.IsNullable"/>,
/// so <see cref="ClickHouseTypeMappingSource"/>'s <c>FindMapping</c> strips
/// <c>Nullable(...)</c> wrappers in <c>ParseStoreTypeName</c> and returns the unwrapped scalar
/// mapping. That convention works for scalar columns but breaks composites: an
/// <c>Array(Nullable(Int32))</c> property is <c>int?[]</c> at the CLR level, so the composite must
/// take element nullability from the element mapping's <see cref="RelationalTypeMapping.ClrType"/>.
/// <para>
/// For a primitive collection, EF Core does model this on
/// <see cref="Microsoft.EntityFrameworkCore.Metadata.IReadOnlyElementType.IsNullable"/>, and the
/// resolver should prefer that channel. It has no equivalent for a <c>Map</c> value or a single
/// <c>Tuple</c> position, so this wrapper stays necessary for those.
/// </para>
/// </para>
/// <para>
/// This wrapper exists for that single purpose: report <c>Nullable&lt;T&gt;</c> as the CLR
/// type while delegating every other concern (data-reader method, read conversion, SQL literal
/// generation, type facets) to the inner scalar mapping. Reference-type elements don't need it — their
/// runtime type is identical with or without the C# nullable-reference annotation —
/// and neither does <c>LowCardinality(T)</c> alone (storage-only encoding, same CLR type).
/// </para>
/// </remarks>
public sealed class ClickHouseNullableElementMapping : RelationalTypeMapping
{
    public RelationalTypeMapping Inner { get; }

    /// <summary>
    /// The CLR type a composite should give this component: <c>Nullable&lt;T&gt;</c>.
    /// </summary>
    /// <remarks>
    /// <see cref="RelationalTypeMapping.ClrType"/> cannot be trusted for this. When the inner
    /// mapping carries a <see cref="Microsoft.EntityFrameworkCore.Storage.ValueConversion.ValueConverter"/>
    /// — an <c>Enum8</c> component does — EF Core takes the mapping's CLR type from the converter's
    /// model type, which is the non-nullable <c>T</c>, and the <c>Nullable&lt;T&gt;</c> asked for in
    /// the constructor is discarded. A composite built from <c>ClrType</c> alone would then be
    /// <c>T[]</c> where the property is <c>T?[]</c>, and the query would fail to compile.
    /// </remarks>
    public Type NullableClrType
        => Nullable.GetUnderlyingType(ClrType) is not null
            ? ClrType
            : typeof(Nullable<>).MakeGenericType(ClrType);

    /// <summary>
    /// The CLR type <paramref name="mapping"/> contributes as a component of a composite. Prefer
    /// this over <see cref="RelationalTypeMapping.ClrType"/> wherever an <c>Array</c>, <c>Map</c>,
    /// <c>Tuple</c> or <c>Variant</c> builds its own CLR type from its components.
    /// </summary>
    public static Type ComponentClrType(RelationalTypeMapping mapping)
        => mapping is ClickHouseNullableElementMapping wrapper ? wrapper.NullableClrType : mapping.ClrType;

    public ClickHouseNullableElementMapping(RelationalTypeMapping inner)
        : base(BuildParameters(inner))
    {
        Inner = inner;
    }

    private ClickHouseNullableElementMapping(RelationalTypeMappingParameters parameters, RelationalTypeMapping inner)
        : base(parameters)
    {
        Inner = inner;
    }

    private static RelationalTypeMappingParameters BuildParameters(RelationalTypeMapping inner)
    {
        if (!inner.ClrType.IsValueType || Nullable.GetUnderlyingType(inner.ClrType) is not null)
            throw new ArgumentException(
                $"ClickHouseNullableElementMapping is only meaningful over non-nullable value-type mappings; got CLR type {inner.ClrType}.",
                nameof(inner));

        return new RelationalTypeMappingParameters(
            new CoreTypeMappingParameters(
                clrType: typeof(Nullable<>).MakeGenericType(inner.ClrType),
                converter: inner.Converter,
                comparer: inner.Comparer,
                keyComparer: inner.KeyComparer,
                providerValueComparer: inner.ProviderValueComparer,
                valueGeneratorFactory: null,
                elementMapping: inner.ElementTypeMapping,
                jsonValueReaderWriter: inner.JsonValueReaderWriter),
            BuildStoreType(inner.StoreType),
            // The store type is the full name with the facets of the inner mapping. With a postfix,
            // EF Core builds the name again from the facets: Nullable(18,2) for Decimal(18,2).
            StoreTypePostfix.None,
            inner.DbType,
            inner.IsUnicode,
            inner.Size,
            inner.IsFixedLength,
            inner.Precision,
            inner.Scale);
    }

    /// <summary>
    /// The inner mapping of an element that is written as <c>Nullable(T)</c> or
    /// <c>LowCardinality(Nullable(T))</c> keeps that text as its store type, because
    /// <c>FindMapping</c> keeps an explicit store type. ClickHouse refuses a second
    /// <c>Nullable(...)</c> around it (code 43), so use the inner store type as it is.
    /// </summary>
    private static string BuildStoreType(string innerStoreType)
        => ClickHouseTypeMappingSource.IsNullableStoreType(innerStoreType)
            ? innerStoreType
            : $"Nullable({innerStoreType})";

    protected override RelationalTypeMapping Clone(RelationalTypeMappingParameters parameters)
        => new ClickHouseNullableElementMapping(parameters, Inner);

    public override MethodInfo GetDataReaderMethod() => Inner.GetDataReaderMethod();

    /// <summary>
    /// The value from the driver can have a different type than the element: <c>DateTime</c> for
    /// <c>DateOnly</c>, or <c>Int64</c> for <c>e.Ids[0] + 1</c>. EF Core checks for NULL before it
    /// calls this conversion.
    /// </summary>
    public override Expression CustomizeDataReaderExpression(Expression expression)
        => Inner.CustomizeDataReaderExpression(expression);

    protected override string GenerateNonNullSqlLiteral(object value) => Inner.GenerateSqlLiteral(value);
}
