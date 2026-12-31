using System.Collections.Concurrent;
using System.Data;
using System.Linq;
using System.Net;
using System.Numerics;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using ClickHouse.Driver.Numerics;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal;

public class ClickHouseTypeMappingSource : RelationalTypeMappingSource
{
    private static readonly RelationalTypeMapping StringMapping = new ClickHouseStringTypeMapping();
    private static readonly RelationalTypeMapping BoolMapping = new ClickHouseBoolTypeMapping();
    private static readonly RelationalTypeMapping ByteMapping = new ClickHouseIntegerTypeMapping("UInt8", typeof(byte), DbType.Byte);
    private static readonly RelationalTypeMapping SByteMapping = new ClickHouseIntegerTypeMapping("Int8", typeof(sbyte), DbType.SByte);
    private static readonly RelationalTypeMapping Int16Mapping = new ClickHouseIntegerTypeMapping("Int16", typeof(short), DbType.Int16);
    private static readonly RelationalTypeMapping UInt16Mapping = new ClickHouseIntegerTypeMapping("UInt16", typeof(ushort), DbType.UInt16);
    private static readonly RelationalTypeMapping Int32Mapping = new ClickHouseInt32TypeMapping();
    private static readonly RelationalTypeMapping UInt32Mapping = new ClickHouseIntegerTypeMapping("UInt32", typeof(uint), DbType.UInt32);
    private static readonly RelationalTypeMapping Int64Mapping = new ClickHouseIntegerTypeMapping("Int64", typeof(long), DbType.Int64);
    private static readonly RelationalTypeMapping UInt64Mapping = new ClickHouseIntegerTypeMapping("UInt64", typeof(ulong), DbType.UInt64);
    private static readonly RelationalTypeMapping Float32Mapping = new ClickHouseFloatTypeMapping();
    private static readonly RelationalTypeMapping Float64Mapping = new ClickHouseDoubleTypeMapping();
    private static readonly RelationalTypeMapping DateTimeMapping = new ClickHouseDateTimeTypeMapping();
    private static readonly RelationalTypeMapping DateTime64Mapping = new ClickHouseDateTime64TypeMapping();
    private static readonly RelationalTypeMapping DateTimeOffsetMapping = new ClickHouseDateTimeOffsetTypeMapping();
    private static readonly RelationalTypeMapping DateOnlyMapping = new ClickHouseDateOnlyTypeMapping();
    private static readonly RelationalTypeMapping GuidMapping = new ClickHouseGuidTypeMapping();
    private static readonly RelationalTypeMapping IPv4Mapping = new ClickHouseIPAddressTypeMapping("IPv4");
    private static readonly RelationalTypeMapping IPv6Mapping = new ClickHouseIPAddressTypeMapping("IPv6");
    private static readonly RelationalTypeMapping Int128Mapping = new ClickHouseBigIntegerTypeMapping("Int128");
    private static readonly RelationalTypeMapping Int256Mapping = new ClickHouseBigIntegerTypeMapping("Int256");
    private static readonly RelationalTypeMapping UInt128Mapping = new ClickHouseBigIntegerTypeMapping("UInt128");
    private static readonly RelationalTypeMapping UInt256Mapping = new ClickHouseBigIntegerTypeMapping("UInt256");
    private static readonly RelationalTypeMapping TimeMapping = new ClickHouseTimeSpanTypeMapping();
    private static readonly RelationalTypeMapping JsonMapping = new ClickHouseJsonTypeMapping();

    // Geo types — structural aliases composed from existing Tuple/Array/Variant mappings.
    // Driver returns Tuple<double, double> (reference tuple) for Point; array-based geo types
    // require reference tuples because Expression.Convert cannot convert Tuple<>[] to ValueTuple<>[].
    private static readonly RelationalTypeMapping GeoPointMapping =
        new ClickHouseTupleTypeMapping([Float64Mapping, Float64Mapping], useValueTuple: false);
    private static readonly RelationalTypeMapping GeoRingMapping =
        new ClickHouseArrayTypeMapping(GeoPointMapping);
    private static readonly RelationalTypeMapping GeoLineStringMapping =
        new ClickHouseArrayTypeMapping(GeoPointMapping);
    private static readonly RelationalTypeMapping GeoPolygonMapping =
        new ClickHouseArrayTypeMapping(GeoRingMapping);
    private static readonly RelationalTypeMapping GeoMultiLineStringMapping =
        new ClickHouseArrayTypeMapping(GeoLineStringMapping);
    private static readonly RelationalTypeMapping GeoMultiPolygonMapping =
        new ClickHouseArrayTypeMapping(GeoPolygonMapping);
    // Alphabetical order matches driver's GeometryType discriminator indices
    private static readonly RelationalTypeMapping GeoGeometryMapping =
        new ClickHouseVariantTypeMapping([
            GeoLineStringMapping,      // 0
            GeoMultiLineStringMapping, // 1
            GeoMultiPolygonMapping,    // 2
            GeoPointMapping,           // 3
            GeoPolygonMapping,         // 4
            GeoRingMapping,            // 5
        ]);

    private static readonly Dictionary<Type, RelationalTypeMapping> ClrTypeMappings = new()
    {
        { typeof(string), StringMapping },
        { typeof(bool), BoolMapping },
        { typeof(byte), ByteMapping },
        { typeof(sbyte), SByteMapping },
        { typeof(short), Int16Mapping },
        { typeof(ushort), UInt16Mapping },
        { typeof(int), Int32Mapping },
        { typeof(uint), UInt32Mapping },
        { typeof(long), Int64Mapping },
        { typeof(ulong), UInt64Mapping },
        { typeof(float), Float32Mapping },
        { typeof(double), Float64Mapping },
        { typeof(DateTime), DateTimeMapping },
        { typeof(DateTimeOffset), DateTimeOffsetMapping },
        { typeof(DateOnly), DateOnlyMapping },
        { typeof(Guid), GuidMapping },
        { typeof(char), StringMapping },
        { typeof(IPAddress), IPv4Mapping },
        { typeof(BigInteger), Int128Mapping },
        { typeof(TimeSpan), TimeMapping },
        { typeof(ClickHouseDecimal), new ClickHouseBigDecimalTypeMapping() },
        { typeof(JsonNode), JsonMapping },
    };

    private static readonly Dictionary<string, RelationalTypeMapping> StoreTypeMappings =
        new(StringComparer.OrdinalIgnoreCase)
        {
            ["String"] = StringMapping,

            ["Int8"] = SByteMapping,
            ["Int16"] = Int16Mapping,
            ["Int32"] = Int32Mapping,
            ["Int64"] = Int64Mapping,
            ["UInt8"] = ByteMapping,
            ["UInt16"] = UInt16Mapping,
            ["UInt32"] = UInt32Mapping,
            ["UInt64"] = UInt64Mapping,

            ["Int128"] = Int128Mapping,
            ["Int256"] = Int256Mapping,
            ["UInt128"] = UInt128Mapping,
            ["UInt256"] = UInt256Mapping,

            ["Float32"] = Float32Mapping,
            ["Float64"] = Float64Mapping,
            ["BFloat16"] = Float32Mapping,

            ["Bool"] = BoolMapping,
            ["UUID"] = GuidMapping,

            ["Date"] = DateOnlyMapping,
            ["Date32"] = DateOnlyMapping,
            ["DateTime"] = DateTimeMapping,
            ["DateTime64"] = DateTime64Mapping,
            ["Time"] = TimeMapping,

            ["Enum8"] = StringMapping,
            ["Enum16"] = StringMapping,
            ["Enum"] = StringMapping,

            ["IPv4"] = IPv4Mapping,
            ["IPv6"] = IPv6Mapping,

            ["Json"] = JsonMapping,

            // Geo types (structural aliases for Tuple/Array/Variant)
            ["Point"] = GeoPointMapping,
            ["Ring"] = GeoRingMapping,
            ["LineString"] = GeoLineStringMapping,
            ["Polygon"] = GeoPolygonMapping,
            ["MultiLineString"] = GeoMultiLineStringMapping,
            ["MultiPolygon"] = GeoMultiPolygonMapping,
            ["Geometry"] = GeoGeometryMapping,
        };

    // Matches a single-quoted string like 'UTC' or 'Asia/Tokyo'
    private static readonly Regex TimezoneRegex = new(@"'([^']+)'", RegexOptions.Compiled);

    /// <summary>ClickHouse reads a bare <c>DateTime64</c> with no argument as precision 3.</summary>
    private const int BareDateTime64Precision = 3;

    // One wrapper for each inner mapping. EF Core caches mappings by a key that holds the element
    // mapping by reference, so a new wrapper for each FindMapping(IElementType) call adds new
    // cache entries each time a model is built.
    private readonly ConcurrentDictionary<RelationalTypeMapping, RelationalTypeMapping> _nullableElementMappings =
        new(ReferenceEqualityComparer.Instance);

    public ClickHouseTypeMappingSource(
        TypeMappingSourceDependencies dependencies,
        RelationalTypeMappingSourceDependencies relationalDependencies)
        : base(dependencies, relationalDependencies)
    {
    }

    protected override string? ParseStoreTypeName(
        string? storeTypeName,
        ref bool? unicode,
        ref int? size,
        ref int? precision,
        ref int? scale)
    {
        if (string.IsNullOrWhiteSpace(storeTypeName))
            return null;

        // Unwrap Nullable(...) and LowCardinality(...) wrappers
        storeTypeName = UnwrapStoreType(storeTypeName);

        var openParen = storeTypeName.IndexOf('(');
        if (openParen < 0)
            return storeTypeName.Trim();

        var baseName = storeTypeName[..openParen].Trim();
        var closeParen = FindMatchingCloseParen(storeTypeName, openParen);
        if (closeParen <= openParen)
            return baseName;

        var args = storeTypeName[(openParen + 1)..closeParen].Trim();

        if (string.Equals(baseName, "FixedString", StringComparison.OrdinalIgnoreCase))
        {
            if (int.TryParse(args, out var fixedSize))
                size = fixedSize;
            return baseName;
        }

        if (string.Equals(baseName, "DateTime64", StringComparison.OrdinalIgnoreCase))
        {
            // Args can be "6" or "6, 'UTC'"
            var parts = args.Split(',', 2);
            if (int.TryParse(parts[0].Trim(), out var p))
                precision = p;
            return baseName;
        }

        if (string.Equals(baseName, "DateTime", StringComparison.OrdinalIgnoreCase))
        {
            // Args is just "'UTC'" — no numeric parts, timezone extracted later
            return baseName;
        }

        // Enum8('a'=1,'b'=2) or Enum16(...) — just return the base name
        if (string.Equals(baseName, "Enum8", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Enum16", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Enum", StringComparison.OrdinalIgnoreCase))
            return baseName;

        // Decimal32(S), Decimal64(S), Decimal128(S), Decimal256(S)
        // These take a single scale argument; precision is fixed per type.
        if (string.Equals(baseName, "Decimal32", StringComparison.OrdinalIgnoreCase))
        {
            precision = 9;
            if (int.TryParse(args, out var s)) scale = s;
            return baseName;
        }

        if (string.Equals(baseName, "Decimal64", StringComparison.OrdinalIgnoreCase))
        {
            precision = 18;
            if (int.TryParse(args, out var s)) scale = s;
            return baseName;
        }

        // Note: Decimal128 (38 digits) and Decimal256 (76 digits) exceed .NET decimal's
        // 28-29 digit precision. Values exceeding .NET's range will throw OverflowException
        // at materialization time. This is a known limitation documented in AGENTS.md.
        if (string.Equals(baseName, "Decimal128", StringComparison.OrdinalIgnoreCase))
        {
            precision = 38;
            if (int.TryParse(args, out var s)) scale = s;
            return baseName;
        }

        if (string.Equals(baseName, "Decimal256", StringComparison.OrdinalIgnoreCase))
        {
            precision = 76;
            if (int.TryParse(args, out var s)) scale = s;
            return baseName;
        }

        // Time64(N)
        if (string.Equals(baseName, "Time64", StringComparison.OrdinalIgnoreCase))
        {
            if (int.TryParse(args, out var p))
                precision = p;
            return baseName;
        }

        // Array(...), Map(...), Tuple(...), Variant(...), Json(...) — return base name, inner parsing in FindMapping
        if (string.Equals(baseName, "Array", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Map", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Tuple", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Variant", StringComparison.OrdinalIgnoreCase)
            || string.Equals(baseName, "Json", StringComparison.OrdinalIgnoreCase))
        {
            return baseName;
        }

        // For everything else (Decimal, etc.), let the base handle it
        return base.ParseStoreTypeName(storeTypeName, ref unicode, ref size, ref precision, ref scale);
    }

    protected override RelationalTypeMapping? FindMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        var clrType = mappingInfo.ClrType;

        // When EF Core's ValuesExpression postprocessing looks up the collection mapping for
        // an inline-values parameter (e.g. uint[] from a local collection join), it passes the
        // element type mapping on the info and requires a collection mapping with ElementTypeMapping
        // set. Resolve through FindArrayMapping directly in that case so we return a
        // ClickHouseArrayTypeMapping (which has ElementTypeMapping wired up) rather than whatever
        // the base may produce via value converters.
        //
        // Only do this when ElementTypeMapping is supplied — otherwise we'd shadow registered
        // store-type aliases like "Polygon" that map Tuple<double,double>[][] to a specific
        // geo composite mapping rather than a plain nested-array mapping.
        if (mappingInfo.ElementTypeMapping is not null
            && (IsCollectionClrType(clrType)
                || string.Equals(mappingInfo.StoreTypeNameBase, "Array", StringComparison.OrdinalIgnoreCase)))
        {
            var arrayMapping = FindArrayMapping(mappingInfo);
            if (arrayMapping is not null)
                return arrayMapping;
        }

        // Call base so plugin/extension type mappings can intercept before our defaults.
        var mapping = base.FindMapping(in mappingInfo)
           ?? FindDateTimeOffsetMapping(mappingInfo)
           ?? FindDateTime64Mapping(mappingInfo)
           ?? FindDateTimeMapping(mappingInfo)
           ?? FindFixedStringMapping(mappingInfo)
           ?? FindTimeMappings(mappingInfo)
           ?? FindArrayMapping(mappingInfo)
           ?? FindMapMapping(mappingInfo)
           ?? FindTupleMapping(mappingInfo)
           ?? FindVariantMapping(mappingInfo)
           ?? FindDynamicMapping(mappingInfo)
           ?? FindJsonMapping(mappingInfo)
           ?? FindEnumMapping(mappingInfo)
           ?? FindExistingMapping(mappingInfo)
           ?? FindDecimalMapping(mappingInfo);

        return mapping is null ? null : PreserveExplicitStoreType(mapping, mappingInfo);
    }

    /// <summary>
    /// Resolves the element of a primitive collection property such as <c>int?[]</c> or
    /// <c>List&lt;int?&gt;</c>. EF Core passes this mapping to <c>FindMapping</c> as the
    /// <see cref="RelationalTypeMappingInfo.ElementTypeMapping"/> of the collection. For a
    /// <c>Nullable&lt;T&gt;</c> element, the mapping has the CLR type <c>Nullable&lt;T&gt;</c> and the
    /// store type <c>Nullable(...)</c>, so the column is <c>Array(Nullable(T))</c>. An explicit
    /// element store type that is not <c>Nullable(...)</c> is kept. The element mapping that EF Core
    /// infers from a column for a parameter does not come through here.
    /// </summary>
    public override CoreTypeMapping? FindMapping(IElementType elementType)
    {
        var mapping = base.FindMapping(elementType);
        if (mapping is not RelationalTypeMapping relationalMapping)
            return mapping;

        var storeType = (string?)elementType[RelationalAnnotationNames.StoreType];
        if (storeType is not null && !IsNullableStoreType(storeType))
            return relationalMapping;

        return WithClrElementNullability(relationalMapping, elementType.ClrType);
    }

    // ParseStoreTypeName may normalize or partially unwrap the store type in order to resolve
    // the underlying CLR mapping. EF Core's Property.GetColumnType() prefers
    // RelationalTypeMapping.StoreType over the user's annotation, so preserve the explicit
    // HasColumnType(...) text verbatim on the resolved mapping.
    private static RelationalTypeMapping PreserveExplicitStoreType(
        RelationalTypeMapping mapping,
        in RelationalTypeMappingInfo mappingInfo)
    {
        var storeTypeName = mappingInfo.StoreTypeName;
        if (string.IsNullOrEmpty(storeTypeName)
            || string.Equals(storeTypeName, mapping.StoreType, StringComparison.Ordinal))
        {
            return mapping;
        }

        // Force StoreTypePostfix.None so the constructor does not rebuild the type name
        // from the inner facets (e.g. Decimal's PrecisionAndScale postfix would produce
        // "LowCardinality(Decimal32(4))(9,4)" otherwise). The local exists because
        // Clone's overload signature takes `in RelationalTypeMappingInfo?`.
        RelationalTypeMappingInfo? cloneInfo = mappingInfo;
        return mapping.Clone(in cloneInfo, storeTypePostfix: StoreTypePostfix.None);
    }

    private static bool IsCollectionClrType(Type? clrType)
    {
        if (clrType is null || clrType == typeof(string) || clrType == typeof(byte[]))
            return false;
        if (clrType.IsArray && clrType.GetArrayRank() == 1)
            return true;
        if (!clrType.IsGenericType)
            return false;
        var def = clrType.GetGenericTypeDefinition();
        return def == typeof(List<>)
            || def == typeof(IEnumerable<>)
            || def == typeof(ICollection<>)
            || def == typeof(IList<>)
            || def == typeof(IReadOnlyList<>)
            || def == typeof(IReadOnlyCollection<>);
    }

    /// <summary>
    /// Resolves <see cref="DateTimeOffset"/> properties. This runs before the
    /// <c>DateTime64</c>/<c>DateTime</c> resolvers and before the store-type aliases, because those
    /// all produce a <see cref="DateTime"/> CLR type. Without it, EF Core would find no mapping and
    /// fall back to <c>DateTimeOffsetToStringConverter</c>, which silently makes a
    /// <c>String</c> column (issue #53).
    /// </summary>
    private static RelationalTypeMapping? FindDateTimeOffsetMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (mappingInfo.ClrType != typeof(DateTimeOffset))
            return null;

        var baseName = mappingInfo.StoreTypeNameBase;
        var storeTypeName = mappingInfo.StoreTypeName;

        // No store type configured — use the UTC-pinned default, but respect HasPrecision(n).
        if (string.IsNullOrWhiteSpace(baseName) && string.IsNullOrWhiteSpace(storeTypeName))
        {
            return mappingInfo.Precision is null
                ? DateTimeOffsetMapping
                : new ClickHouseDateTimeOffsetTypeMapping(
                    mappingInfo.Precision,
                    ClickHouseDateTimeOffsetTypeMapping.DefaultTimezone);
        }

        if (string.Equals(baseName, "DateTime64", StringComparison.OrdinalIgnoreCase))
        {
            // A bare DateTime64 with no argument is precision 3 in ClickHouse, which is what
            // FindDateTime64Mapping assumes as well. Our own default of 7 applies only when the
            // model configures no store type at all.
            return new ClickHouseDateTimeOffsetTypeMapping(
                mappingInfo.Precision ?? BareDateTime64Precision,
                storeTypeName is null ? null : ExtractTimezone(storeTypeName));
        }

        if (string.Equals(baseName, "DateTime", StringComparison.OrdinalIgnoreCase))
        {
            return new ClickHouseDateTimeOffsetTypeMapping(
                precision: null,
                storeTypeName is null ? null : ExtractTimezone(storeTypeName));
        }

        // Any other explicit store type falls through to the resolvers below, which key off the
        // store type rather than the CLR type. Pointing a DateTimeOffset property at an unrelated
        // store type such as String therefore gives that store type's mapping with no converter,
        // and the CLR type will not agree with the property. Use HasConversion<string>() to store
        // the value as text.
        return null;
    }

    private RelationalTypeMapping? FindDateTime64Mapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "DateTime64", StringComparison.OrdinalIgnoreCase))
            return null;

        // Only activate when there are actual parameters to handle
        var storeTypeName = mappingInfo.StoreTypeName;
        if (storeTypeName is null || !storeTypeName.Contains('('))
            return null;

        var precision = mappingInfo.Precision ?? BareDateTime64Precision;
        var timezone = ExtractTimezone(storeTypeName);
        return new ClickHouseDateTime64TypeMapping(precision, timezone);
    }

    private RelationalTypeMapping? FindDateTimeMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "DateTime", StringComparison.OrdinalIgnoreCase))
            return null;

        var storeTypeName = mappingInfo.StoreTypeName;
        if (storeTypeName is null || !storeTypeName.Contains('('))
            return null;

        var timezone = ExtractTimezone(storeTypeName);
        return new ClickHouseDateTimeTypeMapping(timezone);
    }

    private static RelationalTypeMapping? FindFixedStringMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "FixedString", StringComparison.OrdinalIgnoreCase))
            return null;

        var size = mappingInfo.Size;
        if (size is null)
            return null;

        return new ClickHouseFixedStringTypeMapping(size.Value);
    }

    private static RelationalTypeMapping? FindTimeMappings(in RelationalTypeMappingInfo mappingInfo)
    {
        if (string.Equals(mappingInfo.StoreTypeNameBase, "Time64", StringComparison.OrdinalIgnoreCase))
            return new ClickHouseTimeSpanTypeMapping(mappingInfo.Precision);

        return null;
    }

    private RelationalTypeMapping? FindArrayMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        RelationalTypeMapping? elementMapping = null;
        var elementClrTypeHint = GetCollectionElementType(mappingInfo.ClrType);

        // Resolve element mapping from store type: Array(X). When the user wrote
        // HasColumnType("Array(...)"), prefer parsing the inner type from the store
        // type over EF Core's pre-resolved element mapping — the pre-resolved one
        // only reflects the CLR element type and misses LowCardinality/Nullable wrappers
        // that the user explicitly specified. FindComponentMapping threads Nullable(...)
        // through to the returned mapping's CLR type for value-type elements so
        // Array(Nullable(Int32)) naturally composes to int?[].
        if (string.Equals(mappingInfo.StoreTypeNameBase, "Array", StringComparison.OrdinalIgnoreCase)
            && mappingInfo.StoreTypeName is { } storeTypeName)
        {
            var innerType = ExtractInnerType(storeTypeName, "Array");
            if (innerType is null)
                return null;

            elementMapping = FindComponentMapping(innerType, elementClrTypeHint);
        }

        // Fall back to the pre-resolved element type mapping from EF Core (used by
        // ValuesExpression postprocessing for primitive collection parameters).
        elementMapping ??= mappingInfo.ElementTypeMapping as RelationalTypeMapping;

        var clrType = mappingInfo.ClrType;
        var elementClrType = elementClrTypeHint;

        // Resolve element mapping from CLR type if not already resolved
        if (elementMapping is null && elementClrType is not null)
            elementMapping = FindClrComponentMapping(elementClrType);

        if (elementMapping is null)
            return null;

        // T[] is the native storage type — no converter needed.
        if (clrType is null || (clrType.IsArray && clrType.GetArrayRank() == 1))
            return new ClickHouseArrayTypeMapping(elementMapping);

        // List<T> has a dedicated converter and comparer.
        if (clrType.IsGenericType && clrType.GetGenericTypeDefinition() == typeof(List<>))
        {
            var listElementType = clrType.GetGenericArguments()[0];
            var converterType = typeof(ListToArrayConverter<>).MakeGenericType(listElementType);
            var converter = (ValueConverter)Activator.CreateInstance(converterType)!;
            var comparer = ClickHouseArrayTypeMapping.CreateListComparer(listElementType);
            return new ClickHouseArrayTypeMapping(elementMapping, converter, comparer);
        }

        // Interface collection types (IEnumerable<T>, IList<T>, IReadOnlyList<T>, …) use a
        // generic converter that casts T[] up to the interface and materializes via ToArray()
        // on the way back to the provider.
        if (elementClrType is not null)
        {
            var converterType = typeof(EnumerableToArrayConverter<,>).MakeGenericType(clrType, elementClrType);
            var converter = (ValueConverter)Activator.CreateInstance(converterType)!;
            var comparer = ClickHouseArrayTypeMapping.CreateEnumerableComparer(clrType, elementClrType);
            return new ClickHouseArrayTypeMapping(elementMapping, converter, comparer);
        }

        return new ClickHouseArrayTypeMapping(elementMapping);
    }

    /// <summary>
    /// Resolves a mapping for a composite-element store type that may be
    /// <c>Nullable(...)</c>-wrapped. The wrapper is preserved in the returned mapping's
    /// CLR type for value-type elements (via <see cref="ClickHouseNullableElementMapping"/>),
    /// so composite resolvers (Array, Tuple, Map, Variant) can call
    /// <c>elementMapping.ClrType.MakeArrayType()</c> / <c>MakeGenericType(...)</c> and get
    /// the correct nullable-element composite CLR type without per-composite special cases.
    /// <para>
    /// EF Core's scalar nullability lives on <see cref="Microsoft.EntityFrameworkCore.Metadata.IProperty.IsNullable"/>,
    /// which is why <see cref="ParseStoreTypeName"/> strips <c>Nullable(...)</c> and
    /// <c>FindMapping</c> returns the unwrapped scalar mapping. That is correct for a scalar column,
    /// where the property annotation carries nullability separately, but a composite needs the
    /// element nullability in the element mapping's CLR type.
    /// <para>
    /// Note that EF Core does model this for a primitive collection, on
    /// <see cref="Microsoft.EntityFrameworkCore.Metadata.IReadOnlyElementType.IsNullable"/>, which this
    /// resolver does not yet consult. It has no equivalent for a <c>Map</c> value or one <c>Tuple</c>
    /// position, so the store type stays the only channel for those.
    /// </para>
    /// </para>
    /// </summary>
    /// <param name="clrTypeHint">
    /// The component's CLR type, where the model supplies one. Several CLR types share a single
    /// ClickHouse store type — <c>DateTime64</c> serves both <see cref="DateTime"/> and
    /// <see cref="DateTimeOffset"/>, and <c>Date32</c> serves both <see cref="DateTime"/> and
    /// <see cref="DateOnly"/> — so resolving from the store type alone would always pick the
    /// default CLR type and give the composite the wrong element type.
    /// </param>
    private RelationalTypeMapping? FindComponentMapping(string innerStoreType, Type? clrTypeHint = null)
    {
        // Element nullability rides on the store type, so strip Nullable<> from the hint and let
        // the wrapper below re-apply it.
        var hint = clrTypeHint is null ? null : Nullable.GetUnderlyingType(clrTypeHint) ?? clrTypeHint;

        var inner = hint is null ? FindMapping(innerStoreType) : FindComponentMappingForHint(hint, innerStoreType);

        if (inner is null)
            return null;

        if (!IsNullableStoreType(innerStoreType))
            return inner;

        // Reference types and already-nullable mappings pass through unchanged — the runtime
        // CLR type is identical with or without the nullable-reference annotation, and
        // wrapping a Nullable<T> with another Nullable<> isn't a valid CLR type.
        if (!inner.ClrType.IsValueType || Nullable.GetUnderlyingType(inner.ClrType) is not null)
            return inner;

        return new ClickHouseNullableElementMapping(inner);
    }

    /// <summary>
    /// Resolves a component mapping for an explicit store type, for a component whose CLR type the
    /// model states.
    /// </summary>
    /// <remarks>
    /// Asking for the store type and the CLR type together is not enough on its own. A resolver
    /// keyed on the store type may answer with its own default CLR type and ignore the one asked
    /// for — <c>Date32</c> answers <see cref="DateOnly"/> whether or not the property is a
    /// <see cref="DateTime"/>. The composite would then be built from the wrong element type, and
    /// the query would fail to compile with a coercion error naming a type the user never wrote.
    /// So the answer is checked, and a mapping that did not honour the request is not used.
    /// </remarks>
    private RelationalTypeMapping? FindComponentMappingForHint(Type hint, string innerStoreType)
    {
        var withHint = FindMapping(hint, innerStoreType);
        if (withHint is not null && withHint.ClrType == hint)
            return withHint;

        // The store type did not yield the requested CLR type. Ask for the CLR type alone, then
        // keep the store type the model asked for, which is what the column actually is.
        var byClrType = FindMapping(hint);
        if (byClrType is not null)
        {
            if (string.Equals(byClrType.StoreType, innerStoreType, StringComparison.Ordinal))
                return byClrType;

            RelationalTypeMappingInfo? cloneInfo = new RelationalTypeMappingInfo(
                type: hint,
                storeTypeName: innerStoreType,
                storeTypeNameBase: null);
            return byClrType.Clone(in cloneInfo, storeTypePostfix: StoreTypePostfix.None);
        }

        return withHint ?? FindMapping(innerStoreType);
    }

    /// <summary>
    /// Resolves a mapping for a component of a composite CLR type, such as the element of
    /// <c>int?[]</c>, the value of <c>Dictionary&lt;string, int?&gt;</c> or an item of
    /// <c>(int?, string)</c>. For a <c>Nullable&lt;T&gt;</c> component, the returned mapping
    /// has the CLR type <c>Nullable&lt;T&gt;</c> and the store type <c>Nullable(...)</c>, the same
    /// as <see cref="FindComponentMapping"/> gives for a <c>Nullable(...)</c> store type.
    /// </summary>
    private RelationalTypeMapping? FindClrComponentMapping(Type componentClrType)
    {
        var mapping = FindMapping(componentClrType);
        return mapping is null ? null : WithClrElementNullability(mapping, componentClrType);
    }

    /// <summary>
    /// Wraps <paramref name="mapping"/> in a <see cref="ClickHouseNullableElementMapping"/> when
    /// <paramref name="componentClrType"/> is <c>Nullable&lt;T&gt;</c> and the mapping is for
    /// <c>T</c>. EF Core resolves a <c>Nullable&lt;T&gt;</c> CLR type to the mapping of <c>T</c>.
    /// These mappings are returned unchanged: a mapping for a different CLR type (for example
    /// the <c>String</c> mapping of <c>char</c>), a mapping with a value converter (for example an
    /// enum), and a Tuple mapping, because ClickHouse does not allow <c>Nullable(Tuple(...))</c>
    /// (code 43; experimental in some versions).
    /// </summary>
    private RelationalTypeMapping WithClrElementNullability(RelationalTypeMapping mapping, Type componentClrType)
        => Nullable.GetUnderlyingType(componentClrType) is { } underlyingType
           && mapping.ClrType == underlyingType
           && mapping.Converter is null
           && mapping is not ClickHouseTupleTypeMapping
            ? _nullableElementMappings.GetOrAdd(mapping, static inner => new ClickHouseNullableElementMapping(inner))
            : mapping;

    /// <summary>
    /// Returns true when <paramref name="storeType"/> directly or indirectly wraps with
    /// <c>Nullable(...)</c>. LowCardinality is a storage-only wrapper, but composes with
    /// Nullable (<c>LowCardinality(Nullable(T))</c>) so we strip it to check the inner.
    /// </summary>
    public static bool IsNullableStoreType(string storeType)
        => ClickHouseStoreTypeName.IsNullable(storeType);

    private static Type? GetCollectionElementType(Type? clrType)
    {
        if (clrType is null)
            return null;
        if (clrType.IsArray && clrType.GetArrayRank() == 1)
            return clrType.GetElementType();
        if (!clrType.IsGenericType)
            return null;
        var def = clrType.GetGenericTypeDefinition();
        if (def == typeof(List<>)
            || def == typeof(IEnumerable<>)
            || def == typeof(ICollection<>)
            || def == typeof(IList<>)
            || def == typeof(IReadOnlyList<>)
            || def == typeof(IReadOnlyCollection<>))
        {
            return clrType.GetGenericArguments()[0];
        }
        return null;
    }

    private RelationalTypeMapping? FindMapMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        // Resolve from store type: Map(K, V)
        if (string.Equals(mappingInfo.StoreTypeNameBase, "Map", StringComparison.OrdinalIgnoreCase))
        {
            var storeTypeName = mappingInfo.StoreTypeName;
            if (storeTypeName is null)
                return null;

            var innerTypes = ExtractInnerTypes(storeTypeName, "Map", 2);
            if (innerTypes is null)
                return null;

            // Dictionary<K,V> supplies the component CLR types when the model has one.
            var dictionaryArgs = mappingInfo.ClrType is { IsGenericType: true } dictType
                && dictType.GetGenericTypeDefinition() == typeof(Dictionary<,>)
                    ? dictType.GetGenericArguments()
                    : null;

            var keyMapping = FindComponentMapping(innerTypes[0], dictionaryArgs?[0]);
            var valueMapping = FindComponentMapping(innerTypes[1], dictionaryArgs?[1]);
            if (keyMapping is null || valueMapping is null)
                return null;

            return new ClickHouseMapTypeMapping(keyMapping, valueMapping);
        }

        // Resolve from CLR type: Dictionary<K,V>
        var clrType = mappingInfo.ClrType;
        if (clrType is not null && clrType.IsGenericType && clrType.GetGenericTypeDefinition() == typeof(Dictionary<,>))
        {
            var typeArgs = clrType.GetGenericArguments();
            // ClickHouse refuses a Nullable Map key (code 36), so only the value gets Nullable(...).
            var keyMapping = FindMapping(typeArgs[0]);
            var valueMapping = FindClrComponentMapping(typeArgs[1]);
            if (keyMapping is not null && valueMapping is not null)
                return new ClickHouseMapTypeMapping(keyMapping, valueMapping);
        }

        return null;
    }

    private RelationalTypeMapping? FindTupleMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        // Resolve from store type: Tuple(T1, T2, ...)
        if (string.Equals(mappingInfo.StoreTypeNameBase, "Tuple", StringComparison.OrdinalIgnoreCase))
        {
            var storeTypeName = mappingInfo.StoreTypeName;
            if (storeTypeName is null)
                return null;

            var innerTypes = ExtractInnerTypes(storeTypeName, "Tuple");
            if (innerTypes is null || innerTypes.Count == 0)
                return null;

            // A tuple CLR type supplies the component CLR types, provided the arity agrees.
            var tupleArgs = mappingInfo.ClrType is { IsGenericType: true } tupleType
                && ClassifyTupleType(tupleType).IsTuple
                && tupleType.GetGenericArguments() is { } args
                && args.Length == innerTypes.Count
                    ? args
                    : null;

            var elementMappings = new List<RelationalTypeMapping>();
            for (var i = 0; i < innerTypes.Count; i++)
            {
                var mapping = FindComponentMapping(innerTypes[i], tupleArgs?[i]);
                if (mapping is null)
                    return null;
                elementMappings.Add(mapping);
            }

            // If the CLR type is System.Tuple<>, use reference tuples (no conversion needed).
            // Otherwise default to ValueTuple<> (requires conversion from driver's Tuple<>).
            var useValueTuple = !IsReferenceTuple(mappingInfo.ClrType);
            return new ClickHouseTupleTypeMapping(elementMappings, useValueTuple);
        }

        // Resolve from CLR type: ValueTuple<...> or Tuple<...>
        var clrType = mappingInfo.ClrType;
        if (clrType is not null && clrType.IsGenericType)
        {
            var (isTuple, useVt) = ClassifyTupleType(clrType);
            if (isTuple)
            {
                var typeArgs = clrType.GetGenericArguments();
                var elementMappings = new List<RelationalTypeMapping>();
                foreach (var arg in typeArgs)
                {
                    var mapping = FindClrComponentMapping(arg);
                    if (mapping is null)
                        return null;
                    elementMappings.Add(mapping);
                }

                return new ClickHouseTupleTypeMapping(elementMappings, useVt);
            }
        }

        return null;
    }

    private RelationalTypeMapping? FindVariantMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "Variant", StringComparison.OrdinalIgnoreCase))
            return null;

        var storeTypeName = mappingInfo.StoreTypeName;
        if (storeTypeName is null)
            return null;

        var innerTypes = ExtractInnerTypes(storeTypeName, "Variant");
        if (innerTypes is null || innerTypes.Count == 0)
            return null;

        var elementMappings = new List<RelationalTypeMapping>();
        foreach (var innerType in innerTypes)
        {
            var mapping = FindComponentMapping(innerType);
            if (mapping is null)
                return null;
            elementMappings.Add(mapping);
        }

        return new ClickHouseVariantTypeMapping(elementMappings);
    }

    private RelationalTypeMapping? FindDynamicMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "Dynamic", StringComparison.OrdinalIgnoreCase))
            return null;

        return new ClickHouseDynamicTypeMapping(this);
    }

    private static RelationalTypeMapping? FindJsonMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.Equals(mappingInfo.StoreTypeNameBase, "Json", StringComparison.OrdinalIgnoreCase))
            return null;

        // string CLR type + Json store type → specific string Json mapping
        if (mappingInfo.ClrType == typeof(string))
            return StringJsonMapping;

        return JsonMapping;
    }

    // Cached string-specific Json mapping to avoid repeated allocations
     private static readonly RelationalTypeMapping StringJsonMapping = new ClickHouseJsonTypeMapping(typeof(string));

    private static bool IsReferenceTuple(Type? type)
        => type is not null && type.IsGenericType && type.FullName?.StartsWith("System.Tuple`") == true;

    private static (bool IsTuple, bool UseValueTuple) ClassifyTupleType(Type type)
    {
        var fullName = type.GetGenericTypeDefinition().FullName;
        if (fullName?.StartsWith("System.ValueTuple`") == true)
            return (true, true);
        if (fullName?.StartsWith("System.Tuple`") == true)
            return (true, false);
        return (false, false);
    }

    // Cache enum mappings to avoid repeated reflection + converter creation
    private static readonly ConcurrentDictionary<Type, RelationalTypeMapping> EnumMappingCache = new();

    private static RelationalTypeMapping? FindEnumMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        var clrType = mappingInfo.ClrType;
        if (clrType is null || !clrType.IsEnum)
            return null;

        // ClickHouse Enum8/Enum16 values are read/written as strings by the driver.
        // Use EnumToStringConverter to convert between C# enums and strings.
        return EnumMappingCache.GetOrAdd(clrType, enumType => new ClickHouseEnumTypeMapping(enumType));
    }

    private static RelationalTypeMapping? FindExistingMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        if (!string.IsNullOrWhiteSpace(mappingInfo.StoreTypeNameBase) &&
            StoreTypeMappings.TryGetValue(mappingInfo.StoreTypeNameBase, out var aliasMapping1))
        {
            return aliasMapping1;
        }

        if (!string.IsNullOrWhiteSpace(mappingInfo.StoreTypeName) &&
            StoreTypeMappings.TryGetValue(mappingInfo.StoreTypeName, out var aliasMapping2))
        {
            return aliasMapping2;
        }

        if (mappingInfo.ClrType != null &&
            ClrTypeMappings.TryGetValue(mappingInfo.ClrType, out var clrMapping))
        {
            return clrMapping;
        }

        return null;
    }

    private static RelationalTypeMapping? FindDecimalMapping(in RelationalTypeMappingInfo mappingInfo)
    {
        var baseName = mappingInfo.StoreTypeNameBase;
        int? precision = mappingInfo.Precision;
        int? scale = mappingInfo.Scale;
        var useBigDecimal = mappingInfo.ClrType == typeof(ClickHouseDecimal);

        // Tier 1d: Decimal32/64/128/256 with fixed max precision
        if (string.Equals(baseName, "Decimal32", StringComparison.OrdinalIgnoreCase))
            precision ??= 9;
        else if (string.Equals(baseName, "Decimal64", StringComparison.OrdinalIgnoreCase))
            precision ??= 18;
        else if (string.Equals(baseName, "Decimal128", StringComparison.OrdinalIgnoreCase))
            precision ??= 38;
        else if (string.Equals(baseName, "Decimal256", StringComparison.OrdinalIgnoreCase))
            precision ??= 76;
        else if (!useBigDecimal
                 && mappingInfo.ClrType != typeof(decimal)
                 && !string.Equals(baseName, "Decimal", StringComparison.OrdinalIgnoreCase))
            return null;

        // ClickHouseDecimal supports the full range; .NET decimal is limited to 28-29 digits.
        if (useBigDecimal)
            return new ClickHouseBigDecimalTypeMapping(precision, scale);

        return new ClickHouseDecimalTypeMapping(precision, scale);
    }

    private static string? ExtractTimezone(string storeTypeName)
    {
        var match = TimezoneRegex.Match(storeTypeName);
        return match.Success ? match.Groups[1].Value : null;
    }

    /// <summary>
    /// Strips Nullable(...) and LowCardinality(...) wrappers from a store type name.
    /// Handles nesting: LowCardinality(Nullable(String)) → String
    /// </summary>
    private static string UnwrapStoreType(string storeTypeName)
    {
        var s = storeTypeName.Trim();
        while (true)
        {
            if (TryUnwrapPrefix(s, "Nullable", out var inner)
                || TryUnwrapPrefix(s, "LowCardinality", out inner))
            {
                s = inner;
                continue;
            }

            break;
        }

        return s;
    }

    private static bool TryUnwrapPrefix(string s, string prefix, out string inner)
        => ClickHouseStoreTypeName.TryUnwrap(s, prefix, out inner);

    /// <summary>
    /// Extracts the single inner type from a parameterized store type like Array(Int32).
    /// </summary>
    private static string? ExtractInnerType(string storeTypeName, string prefix)
    {
        var types = ExtractInnerTypes(storeTypeName, prefix, 1);
        return types?.Count == 1 ? types[0] : null;
    }

    /// <summary>
    /// Splits the inner types of a parameterized store type, respecting nested parens
    /// and single-quoted string literals (so commas/parens inside enum value names
    /// like Enum8(',' = 1, ';' = 2) or 'a)b' do not corrupt the parse).
    /// Example: Map(String, Array(Int32)) → ["String", "Array(Int32)"]
    /// </summary>
    private static List<string>? ExtractInnerTypes(string storeTypeName, string prefix, int? expectedCount = null)
    {
        var openParen = prefix.Length;
        if (storeTypeName.Length <= openParen + 2
            || storeTypeName[openParen] != '(')
            return null;

        var closeParen = FindMatchingCloseParen(storeTypeName, openParen);
        if (closeParen < 0)
            return null;

        var inner = storeTypeName[(openParen + 1)..closeParen];
        var results = SplitTopLevel(inner);

        if (expectedCount.HasValue && results.Count != expectedCount.Value)
            return null;

        return results;
    }

    private static List<string> SplitTopLevel(string input)
    {
        var results = new List<string>();
        var depth = 0;
        var start = 0;
        var inQuote = false;

        for (var i = 0; i < input.Length; i++)
        {
            var c = input[i];

            if (c == '\'')
            {
                // ClickHouse uses doubled '' as the in-string apostrophe escape.
                if (inQuote && i + 1 < input.Length && input[i + 1] == '\'')
                {
                    i++;
                    continue;
                }

                inQuote = !inQuote;
                continue;
            }

            if (inQuote) continue;

            if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ',' && depth == 0)
            {
                results.Add(input[start..i].Trim());
                start = i + 1;
            }
        }

        results.Add(input[start..].Trim());

        return results;
    }

    /// <summary>
    /// Finds the matching closing paren for the opening paren at the given index,
    /// ignoring parens that appear inside single-quoted string literals.
    /// </summary>
    private static int FindMatchingCloseParen(string s, int openParenIndex)
        => ClickHouseStoreTypeName.FindClosingParen(s, openParenIndex);
}
