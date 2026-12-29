#pragma warning disable EF9100

using System.Collections.Concurrent;
using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

/// <summary>
/// Lets a composite mapping (Array, Map, Tuple) apply its component mappings' own read conversions
/// to each component of a value that the driver returned.
/// </summary>
/// <remarks>
/// <para>
/// A composite mapping reads its whole column through <c>GetValue</c>, so the component mappings'
/// read pipeline never runs. Where a component's CLR type differs from the type the driver produces,
/// casting the whole composite throws <see cref="InvalidCastException"/>. The composite must instead
/// be rebuilt component by component, reusing each component mapping's existing conversion rather
/// than repeating it here.
/// </para>
/// <para>
/// A component read has the same two steps EF Core applies to a scalar column:
/// <list type="number">
///   <item><description>
///     <see cref="RelationalTypeMapping.CustomizeDataReaderExpression"/> turns the raw driver value
///     into the provider CLR type — this is where <see cref="DateTimeOffset"/> and
///     <see cref="DateOnly"/> are built from the <see cref="DateTime"/> the driver returns.
///   </description></item>
///   <item><description>
///     The mapping's <see cref="RelationalTypeMapping.Converter"/> turns the provider CLR type into
///     the model CLR type — this is where an <c>Enum8</c> component becomes a C# <c>enum</c> and an
///     <c>Array(T)</c> component becomes a <c>List&lt;T&gt;</c>.
///   </description></item>
/// </list>
/// Both steps are needed. Applying only the first would leave a component mapping that carries a
/// converter readable as its provider type but not as the type the property declares.
/// </para>
/// </remarks>
internal static class ClickHouseComponentConversion
{
    // Keyed by (mapping, target type). The compiled converter is embedded in the materializer as a
    // constant, so it is built once per mapping rather than once per row.
    private sealed record ComponentReader(LambdaExpression Quotable, Delegate Compiled);

    private static readonly ConcurrentDictionary<(RelationalTypeMapping Mapping, Type Target), ComponentReader> ReaderCache = new();
    private static readonly ConcurrentDictionary<RelationalTypeMapping, bool> NeedsConversionCache = new();

    /// <summary>
    /// Set while EF Core is generating precompiled query source. Composite readers then reject
    /// <see cref="ValueConverter"/> expressions that capture runtime state, which cannot be emitted
    /// as C#. Ordinary queries still compile those converters.
    /// </summary>
    internal static readonly AsyncLocal<bool> IsPrecompiling = new();

    /// <summary>
    /// Reports whether reading <paramref name="mapping"/> changes the value the driver produced.
    /// </summary>
    /// <remarks>
    /// Cached, because a nested composite's answer depends on its own components' answers and the
    /// probe below builds a throw-away sub-tree to find out.
    /// </remarks>
    public static bool NeedsConversion(RelationalTypeMapping mapping)
        => NeedsConversionCache.GetOrAdd(mapping, static m =>
        {
            // A value converter always changes the value.
            if (m.Converter is not null)
                return true;

            // CustomizeDataReaderExpression returns its argument unchanged when a mapping needs no
            // conversion, so reference equality against a probe is a reliable test.
            var probe = Expression.Parameter(typeof(object), "component");
            return !ReferenceEquals(m.CustomizeDataReaderExpression(probe), probe);
        });

    /// <summary>
    /// Reports whether a composite that the driver already produced at the target CLR type may be
    /// returned unchanged, instead of being rebuilt component by component.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Rebuilding is only needed where reading a component changes its value. The composite
    /// mappings therefore keep a fast path for a driver value that already has the target type —
    /// which earns its keep for a nested composite such as <c>Array(Array(Int32))</c>, where the
    /// inner mapping's read is a cast and nothing more.
    /// </para>
    /// <para>
    /// That fast path is only sound where matching CLR types prove there is nothing left to do.
    /// It holds for <see cref="RelationalTypeMapping.CustomizeDataReaderExpression"/>: every
    /// component mapping that uses it either changes the CLR type — <see cref="DateTimeOffset"/>
    /// and <see cref="DateOnly"/> are both built from a <see cref="DateTime"/> — or coerces a
    /// numeric type the driver may return too wide, which is a no-op once the type already matches.
    /// It does not hold for a <see cref="RelationalTypeMapping.Converter"/>, which is free to
    /// change the value while keeping the CLR type. So a component that carries one is always
    /// rebuilt.
    /// </para>
    /// </remarks>
    /// <remarks>
    /// <para>
    /// The check recurses. A composite component carries no converter of its own — an
    /// <c>Array(T)</c> read as <c>T[]</c> does not — so looking only at the immediate mapping would
    /// report that an <c>Array(Array(T))</c> element needs nothing done, and the fast path would
    /// return the driver's value with the innermost components left unconverted.
    /// </para>
    /// </remarks>
    public static bool CanPassThrough(RelationalTypeMapping mapping)
    {
        if (mapping.Converter is not null)
            return false;

        return mapping switch
        {
            ClickHouseNullableElementMapping nullable => CanPassThrough(nullable.Inner),
            ClickHouseArrayTypeMapping array => CanPassThrough(array.ElementMapping),
            ClickHouseMapTypeMapping map => CanPassThrough(map.KeyMapping) && CanPassThrough(map.ValueMapping),
            ClickHouseTupleTypeMapping tuple => tuple.ElementMappings.All(CanPassThrough),
            _ => true
        };
    }

    /// <summary>
    /// Returns an expression of type <c>Func&lt;object, TComponent&gt;</c> that reads one component,
    /// where <c>TComponent</c> is <paramref name="componentType"/>.
    /// </summary>
    /// <remarks>
    /// The converter is compiled once per mapping and embedded as a liftable constant. An inline
    /// <see cref="Expression.Lambda(Expression, ParameterExpression[])"/> would instead be rebuilt on
    /// every materialization, allocating a delegate per row for every composite column. The compiled
    /// delegate is the runtime value; the quotable lambda is what EF Core emits into precompiled
    /// query source.
    /// </remarks>
    public static Expression CreateConverter(RelationalTypeMapping mapping, Type componentType)
    {
        var reader = GetReader(mapping, componentType);
        return Lift(reader.Compiled, reader.Quotable, "componentReader");
    }

    /// <summary>
    /// Returns an expression of type <c>Func&lt;object, object?&gt;[]</c> holding one reader per mapping.
    /// </summary>
    public static Expression CreateComponentReaders(IReadOnlyList<RelationalTypeMapping> mappings)
    {
        var readers = mappings.Select(m => GetReader(m, typeof(object))).ToArray();

        var compiled = readers.Select(r => (Func<object, object?>)r.Compiled).ToArray();
        var resolver = Expression.NewArrayInit(
            typeof(Func<object, object?>),
            readers.Select(Expression (r) => r.Quotable));

        return Lift(compiled, resolver, "componentReaders");
    }


    private static Expression Lift(object runtimeValue, Expression resolverBody, string variableName)
    {
        var context = Expression.Parameter(typeof(MaterializerLiftableConstantContext), "context");

        // EF's non-precompiled pipeline only accepts a resolver shaped
        // Func<MaterializerLiftableConstantContext, object>, so the body is boxed to object.
        // The liftable constant keeps the real type.
        var resolver = Expression.Lambda<Func<MaterializerLiftableConstantContext, object>>(
            Expression.Convert(resolverBody, typeof(object)),
            context);

        return new LiftableConstantExpression(
            runtimeValue,
            resolver,
            variableName,
            resolverBody.Type);
    }

    private static ComponentReader BuildReader(RelationalTypeMapping mapping, Type componentType)
    {
        // EF Core's precompiled-query optimizer compares parameter expressions by name, and it
        // walks into lambda bodies while looking for common fragments. Two readers that share a
        // parameter name — a typed Array/Map reader and a boxed Tuple reader for the same
        // component, or DateTimeOffset[] and DateTimeOffset?[] — then look like they share the
        // inner conversion call. The optimizer lifts that call out of the lambdas, and the
        // generated source no longer compiles. A name unique to this mapping and target type
        // keeps those fragments distinct, while identical readers still share a cached lambda.
        var parameter = Expression.Parameter(typeof(object), ReaderParameterName(mapping, componentType));
        var body = mapping.CustomizeDataReaderExpression(parameter);

        if (mapping.Converter is { } valueConverter)
        {
            EnsureConverterQuotable(mapping, valueConverter);
            body = Coerce(body, valueConverter.ProviderClrType, mapping, componentType);
            body = Expression.Invoke(valueConverter.ConvertFromProviderExpression, body);
        }

        body = Coerce(body, componentType, mapping, componentType);

        var delegateType = typeof(Func<,>).MakeGenericType(typeof(object), componentType);

        // A nested composite's own CustomizeDataReaderExpression already returned liftable constants.
        // Neither lambda can keep them: the compiled one would not compile, and the quotable one
        // must not hold a constant. So each gets the matching replacement.
        var runtime = Expression.Lambda(delegateType, new LiftedConstantInliner(useResolvers: false).Visit(body), parameter);
        var quotable = Expression.Lambda(delegateType, new LiftedConstantInliner(useResolvers: true).Visit(body), parameter);

        return new ComponentReader(quotable, runtime.Compile());
    }

    private sealed class LiftedConstantInliner(bool useResolvers) : ExpressionVisitor
    {
        protected override Expression VisitExtension(Expression node)
        {
            if (node is not LiftableConstantExpression lifted)
                return base.VisitExtension(node);

            // Runtime path: back to the prebuilt delegate, so a nested reader costs nothing per row.
            if (!useResolvers)
                return lifted.OriginalExpression;

            // Quotable path: the resolver body, without the object box added by Lift().
            var body = lifted.ResolverExpression.Body;
            if (body is UnaryExpression { NodeType: ExpressionType.Convert } box && body.Type == typeof(object))
                body = box.Operand;

            return Visit(body);
        }
    }

    private static ComponentReader GetReader(RelationalTypeMapping mapping, Type componentType)
    {
        if (mapping.Converter is { } converter)
            EnsureConverterQuotable(mapping, converter);

        return ReaderCache.GetOrAdd(
            (mapping, componentType),
            static key => BuildReader(key.Mapping, key.Target));
    }

    /// <summary>
    /// Builds a C# identifier unique to this mapping and target type, used as the reader lambda
    /// parameter name.
    /// </summary>
    private static string ReaderParameterName(RelationalTypeMapping mapping, Type componentType)
    {
        var raw = $"{mapping.StoreType}_{mapping.ClrType.Name}_{componentType.Name}";
        if (mapping.Converter is { } converter)
        {
            raw += $"_conv_{converter.ProviderClrType.Name}_{converter.ModelClrType.Name}_{converter.ConvertFromProviderExpression}";
        }

        var chars = new char[raw.Length + 1];
        chars[0] = 'c';
        for (var i = 0; i < raw.Length; i++)
        {
            var ch = raw[i];
            chars[i + 1] = char.IsLetterOrDigit(ch) ? ch : '_';
        }

        return new string(chars);
    }

    private static void EnsureConverterQuotable(RelationalTypeMapping mapping, ValueConverter converter)
    {
        // A captured local becomes a non-literal constant. EF Core then lifts the closed-over
        // parameter out of the reader lambda and the generated precompiled source does not compile.
        // Runtime queries can still compile the converter, so the check is limited to precompilation.
        if (!IsPrecompiling.Value || !ContainsNonLiteralConstant(converter.ConvertFromProviderExpression))
            return;

        throw new NotSupportedException(
            $"The ClickHouse provider cannot precompile a query that reads a composite component of store type '{mapping.StoreType}' "
            + "because its ValueConverter captures runtime state. Use a converter whose expression tree contains only literals and "
            + "public member or static calls, or run the query without precompilation.");
    }

    private static bool ContainsNonLiteralConstant(Expression expression)
    {
        var finder = new NonLiteralConstantFinder();
        finder.Visit(expression);
        return finder.Found;
    }

    private sealed class NonLiteralConstantFinder : ExpressionVisitor
    {
        public bool Found { get; private set; }

        public override Expression? Visit(Expression? node)
            => Found ? node : base.Visit(node);

        protected override Expression VisitConstant(ConstantExpression node)
        {
            if (!LiftableConstantExpressionHelpers.IsLiteral(node.Value))
                Found = true;

            return node;
        }
    }

    private static Expression Coerce(
        Expression expression,
        Type targetType,
        RelationalTypeMapping mapping,
        Type componentType)
    {
        if (expression.Type == targetType)
            return expression;

        try
        {
            return Expression.Convert(expression, targetType);
        }
        catch (InvalidOperationException ex)
        {
            // Without this the user sees EF Core's bare "No coercion operator is defined between
            // types ...", which names two CLR types they never wrote.
            throw new NotSupportedException(
                $"The ClickHouse provider cannot read a component of store type '{mapping.StoreType}' "
                + $"as '{componentType}'. Reading it produces '{expression.Type}', and no conversion "
                + $"to '{targetType}' exists. Change the property type to match the column, or set an "
                + $"explicit column type with HasColumnType(...).",
                ex);
        }
    }
}
