using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

/// <summary>
/// Applies the read conversions of the component mappings to a value of an <c>Array</c>, <c>Map</c> or
/// <c>Tuple</c> column.
/// </summary>
/// <remarks>
/// EF Core reads a composite column with one <c>GetValue</c> call, so it does not apply the conversions of
/// the components. A cast of the full value fails when a component has a different CLR type than the
/// driver gives: the driver gives <see cref="DateTime"/> for <see cref="DateOnly"/> and
/// <see cref="DateTimeOffset"/>. The composite mapping then makes a new value, one component at a time.
/// </remarks>
internal static class ClickHouseComponentConversion
{
    /// <summary>The mappings of the components of a composite mapping. Empty for a scalar mapping.</summary>
    public static IReadOnlyList<RelationalTypeMapping> GetComponents(RelationalTypeMapping mapping)
        => mapping switch
        {
            ClickHouseNullableElementMapping nullable => [nullable.Inner],
            ClickHouseArrayTypeMapping array => [array.ElementMapping],
            ClickHouseMapTypeMapping map => [map.KeyMapping, map.ValueMapping],
            ClickHouseTupleTypeMapping tuple => tuple.ElementMappings,
            _ => []
        };

    /// <summary>
    /// Whether a component of this mapping can need a conversion. When none does, a cast of the full
    /// composite is sufficient.
    /// </summary>
    public static bool NeedsConversion(RelationalTypeMapping mapping)
    {
        // The driver gives System.Tuple<> for each tuple.
        if (mapping.Converter is not null || mapping is ClickHouseTupleTypeMapping && mapping.ClrType.IsValueType)
            return true;

        var components = GetComponents(mapping);
        if (components.Count > 0)
            return components.Any(NeedsConversion);

        // A mapping without a conversion returns the expression that it gets.
        var value = Expression.Parameter(typeof(object), "value");
        return mapping.CustomizeDataReaderExpression(value) != value;
    }

    /// <summary>
    /// Whether a value from the driver that already has the CLR type of the mapping is correct as it is.
    /// This is not the case for a component with a value converter, because a converter can change the
    /// value and keep the CLR type.
    /// </summary>
    public static bool CanKeepTypedValue(RelationalTypeMapping mapping)
        => mapping.Converter is null && GetComponents(mapping).All(CanKeepTypedValue);

    /// <summary>
    /// Compiles a <c>Func&lt;object, componentType&gt;</c> that converts one component. As for a scalar
    /// column, it applies <see cref="RelationalTypeMapping.CustomizeDataReaderExpression"/> and then the
    /// value converter.
    /// </summary>
    /// <remarks>
    /// The composite mappings put the compiled delegate into the read expression as a constant. With a
    /// nested lambda expression, each row allocates a delegate.
    /// </remarks>
    public static Delegate CompileConverter(RelationalTypeMapping mapping, Type componentType)
    {
        var value = Expression.Parameter(typeof(object), "value");
        var body = mapping.CustomizeDataReaderExpression(value);

        if (mapping.Converter is { } converter)
        {
            body = Expression.Invoke(
                converter.ConvertFromProviderExpression,
                Expression.Convert(body, converter.ProviderClrType));
        }

        return Expression.Lambda(
                typeof(Func<,>).MakeGenericType(typeof(object), componentType),
                Expression.Convert(body, componentType),
                value)
            .Compile();
    }

    /// <summary>
    /// Applies a compiled converter to one component. A NULL throws when the component type does not
    /// accept null, because the default value of the type is not the value in the column.
    /// </summary>
    public static T Convert<T>(object? component, Func<object, T> converter)
    {
        if (component is not (null or DBNull))
            return converter(component);

        return default(T) is null
            ? default!
            : throw new InvalidCastException(
                $"A component of the column is NULL, but its type in the model is '{typeof(T)}', which does not accept null.");
    }
}
