using System.Data.Common;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

public class ClickHouseTupleTypeMapping : RelationalTypeMapping
{
    private static readonly MethodInfo GetValueMethod =
        typeof(DbDataReader).GetRuntimeMethod(nameof(DbDataReader.GetValue), [typeof(int)])!;

    private static readonly MethodInfo ConvertMethod =
        typeof(ClickHouseCompositeMaterialization).GetMethod(nameof(ClickHouseCompositeMaterialization.ConvertTuple))!;

    public IReadOnlyList<RelationalTypeMapping> ElementMappings { get; }

    public ClickHouseTupleTypeMapping(IReadOnlyList<RelationalTypeMapping> elementMappings, bool useValueTuple = true)
        : base(
            new RelationalTypeMappingParameters(
                new CoreTypeMappingParameters(
                    MakeTupleType(
                        elementMappings.Select(ClickHouseNullableElementMapping.ComponentClrType).ToArray(),
                        useValueTuple)),
                FormatStoreType(elementMappings),
                dbType: System.Data.DbType.Object))
    {
        ElementMappings = elementMappings;
    }

    protected ClickHouseTupleTypeMapping(
        RelationalTypeMappingParameters parameters,
        IReadOnlyList<RelationalTypeMapping> elementMappings)
        : base(parameters)
    {
        ElementMappings = elementMappings;
    }

    protected override RelationalTypeMapping Clone(RelationalTypeMappingParameters parameters)
        => new ClickHouseTupleTypeMapping(parameters, ElementMappings);

    public override MethodInfo GetDataReaderMethod()
        => GetValueMethod;

    public override Expression CustomizeDataReaderExpression(Expression expression)
    {
        // Two reasons to rebuild: the driver returns System.Tuple<> even where the CLR type is a
        // ValueTuple<>, and a component whose CLR type differs from what the driver produces
        // (DateTimeOffset and DateOnly both arrive as DateTime) cannot be cast in place.
        var needsComponentConversion = ElementMappings.Any(ClickHouseComponentConversion.NeedsConversion);

        if (!ClrType.IsValueType && !needsComponentConversion)
            return Expression.Convert(expression, ClrType);

        // The readers are lifted: normal compilation resolves the array once, precompiled-query
        // generation emits a local initialized from NewArrayInit. Either way the materializer
        // itself does not allocate the array per row.
        var componentConverters = ClickHouseComponentConversion.CreateComponentReaders(ElementMappings);

        return Expression.Call(
            ConvertMethod.MakeGenericMethod(ClrType),
            expression,
            componentConverters,
            Expression.Constant(ElementMappings.All(ClickHouseComponentConversion.CanPassThrough)));
    }

    protected override string GenerateNonNullSqlLiteral(object value)
    {
        var tuple = (ITuple)value;
        var sb = new StringBuilder("(");
        for (var i = 0; i < tuple.Length; i++)
        {
            if (i > 0) sb.Append(", ");
            var element = tuple[i];
            sb.Append(element is null ? "NULL" : ElementMappings[i].GenerateSqlLiteral(element));
        }
        sb.Append(')');
        return sb.ToString();
    }

    private static string FormatStoreType(IReadOnlyList<RelationalTypeMapping> elementMappings)
        => $"Tuple({string.Join(", ", elementMappings.Select(m => m.StoreType))})";

    private static Type MakeTupleType(Type[] elementTypes, bool useValueTuple)
    {
        if (elementTypes.Length is 0 or > 7)
            throw new NotSupportedException($"Tuples with {elementTypes.Length} elements are not supported. Supported range: 1-7.");

        var genericDef = useValueTuple
            ? elementTypes.Length switch
            {
                1 => typeof(ValueTuple<>),
                2 => typeof(ValueTuple<,>),
                3 => typeof(ValueTuple<,,>),
                4 => typeof(ValueTuple<,,,>),
                5 => typeof(ValueTuple<,,,,>),
                6 => typeof(ValueTuple<,,,,,>),
                7 => typeof(ValueTuple<,,,,,,>),
                _ => throw new NotSupportedException($"Tuples with {elementTypes.Length} elements are not supported.")
            }
            : elementTypes.Length switch
            {
                1 => typeof(Tuple<>),
                2 => typeof(Tuple<,>),
                3 => typeof(Tuple<,,>),
                4 => typeof(Tuple<,,,>),
                5 => typeof(Tuple<,,,,>),
                6 => typeof(Tuple<,,,,,>),
                7 => typeof(Tuple<,,,,,,>),
                _ => throw new NotSupportedException($"Tuples with {elementTypes.Length} elements are not supported.")
            };

        return genericDef.MakeGenericType(elementTypes);
    }
}
