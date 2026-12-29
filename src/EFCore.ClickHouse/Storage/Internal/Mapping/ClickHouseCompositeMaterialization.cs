using System.Collections;
using System.Collections.Concurrent;
using System.ComponentModel;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

/// <summary>
/// Helpers that composite type mappings (Array, Map, Tuple) call from materializer expressions.
/// </summary>
/// <remarks>
/// This is a provider-internal API. It is public only because code generated for precompiled
/// queries calls it directly and lives in the user's assembly. It is not intended to be used from
/// application code and may change or be removed in any release without notice.
/// </remarks>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class ClickHouseCompositeMaterialization
{
    // Cache the compiled constructor and its component types per tuple type, to avoid
    // Activator.CreateInstance and reflection per row.
    private static readonly ConcurrentDictionary<Type, (Delegate Factory, Type[] ComponentTypes)> ConstructorCache = new();

    /// <summary>
    /// Rebuilds the driver's tuple as <typeparamref name="T"/>, converting each component.
    /// Handles both <see cref="ValueTuple"/> and <see cref="Tuple"/> targets, since both expose a
    /// constructor taking every component.
    /// </summary>
    public static T ConvertTuple<T>(
        object value,
        Func<object, object?>[] convertComponents,
        bool canPassThrough)
    {
        // A ValueTuple target never takes this path, because the driver returns System.Tuple<>.
        // See ClickHouseComponentConversion.CanPassThrough for the component condition.
        if (canPassThrough && value is T alreadyTyped)
            return alreadyTyped;

        if (value is not ITuple tuple)
            throw new InvalidCastException($"Cannot convert {value.GetType()} to {typeof(T)}");

        if (tuple.Length != convertComponents.Length)
            throw new InvalidCastException(
                $"Cannot convert {value.GetType()} to {typeof(T)}: the value has {tuple.Length} "
                + $"components but the mapping expects {convertComponents.Length}.");

        // NativeAOT: this builds the constructor delegate with Expression.Compile() at runtime. That
        // works for precompiled queries without AOT but would need an emitted Expression.New for
        // full NativeAOT support. Tracked separately.
        var (factory, componentTypes) = ConstructorCache.GetOrAdd(typeof(T), static type =>
        {
            var constructor = type.GetConstructors()[0];
            var ctorParams = constructor.GetParameters();
            var argsParam = Expression.Parameter(typeof(object[]), "args");
            var bodyArgs = new Expression[ctorParams.Length];

            for (var j = 0; j < ctorParams.Length; j++)
            {
                bodyArgs[j] = Expression.Convert(
                    Expression.ArrayIndex(argsParam, Expression.Constant(j)),
                    ctorParams[j].ParameterType);
            }

            return (
                (Delegate)Expression.Lambda<Func<object[], T>>(
                    Expression.New(constructor, bodyArgs), argsParam).Compile(),
                Array.ConvertAll(ctorParams, p => p.ParameterType));
        });

        var args = new object?[tuple.Length];

        for (var i = 0; i < tuple.Length; i++)
        {
            var component = tuple[i];

            if (component is null or DBNull)
            {
                // The array and map helpers substitute default(T) for a null component. A tuple slot
                // cannot: the constructor takes it positionally, so a null on a non-nullable
                // value-type slot would fail inside the compiled factory as a NullReferenceException.
                // ClickHouse only returns NULL for a Nullable(...) slot, so reaching this means the
                // column and the CLR tuple disagree — say so plainly.
                if (componentTypes[i].IsValueType && Nullable.GetUnderlyingType(componentTypes[i]) is null)
                {
                    throw new InvalidCastException(
                        $"Cannot convert {value.GetType()} to {typeof(T)}: component {i} is NULL but "
                        + $"'{componentTypes[i]}' is not nullable. Declare that tuple component as "
                        + $"'{componentTypes[i]}?', or make the column non-nullable.");
                }

                args[i] = null;
                continue;
            }

            args[i] = convertComponents[i](component);
        }
        

        return ((Func<object[], T>)factory)(args!);
    }

    /// <summary>
    /// Rebuilds the driver's map as <c>Dictionary&lt;TKey, TValue&gt;</c>, converting each key and
    /// value. Nested composites compose through this the same way arrays do.
    /// </summary>
    public static Dictionary<TKey, TValue> ConvertMap<TKey, TValue>(
        object value,
        Func<object, TKey> convertKey,
        Func<object, TValue> convertValue,
        bool canPassThrough)
        where TKey : notnull
    {
        // See ClickHouseComponentConversion.CanPassThrough for when a dictionary the driver already
        // typed needs no rebuilding.
        if (canPassThrough && value is Dictionary<TKey, TValue> alreadyTyped)
            return alreadyTyped;

        var source = (IDictionary)value;
        var result = new Dictionary<TKey, TValue>(source.Count);

        foreach (DictionaryEntry entry in source)
        {
            result[convertKey(entry.Key)] =
                entry.Value is null or DBNull ? default! : convertValue(entry.Value);
        }

        return result;
    }

    /// <summary>
    /// Rebuilds the driver's array as <c>TElement[]</c>, converting each element. Nested composites
    /// compose through this: an <c>Array(Array(DateTime64))</c> element mapping is itself a
    /// <see cref="ClickHouseArrayTypeMapping"/>, so its own conversion runs per element.
    /// </summary>
    public static TElement[] ConvertArray<TElement>(
        object value,
        Func<object, TElement> convertElement,
        bool canPassThrough)
    {
        // The driver often already produces the target type, for example Array(Int32) -> int[].
        // See ClickHouseComponentConversion.CanPassThrough for when that proves there is no work
        // left to do.
        if (canPassThrough && value is TElement[] alreadyTyped)
            return alreadyTyped;

        var source = (Array)value;
        var result = new TElement[source.Length];

        for (var i = 0; i < source.Length; i++)
        {
            var element = source.GetValue(i);
            result[i] = element is null or DBNull ? default! : convertElement(element);
        }

        return result;
    }
}