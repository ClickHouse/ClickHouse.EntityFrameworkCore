using System.Globalization;
using System.Linq.Expressions;
using ClickHouse.EntityFrameworkCore.Metadata.Internal;
using ClickHouse.EntityFrameworkCore.Query.Expressions.Internal;
using ClickHouse.EntityFrameworkCore.Storage.Internal;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Query.Internal;

public class ClickHouseQuerySqlGenerator : QuerySqlGenerator
{
    private int _selectDepth;
    private readonly HashSet<string> _parameterNames = [];

    public ClickHouseQuerySqlGenerator(QuerySqlGeneratorDependencies dependencies)
        : base(dependencies)
    {
    }

    protected override Expression VisitSelect(SelectExpression selectExpression)
    {
        _selectDepth++;
        try
        {
            return base.VisitSelect(selectExpression);
        }
        finally
        {
            _selectDepth--;
        }
    }

    /// <summary>
    /// EF Core does not write the alias of a projected column when the alias is equal to the
    /// column name. ClickHouse names an unaliased <c>t.col</c> as <c>t.col</c>, not <c>col</c>,
    /// when an earlier table in the same FROM clause also has a column <c>col</c>. An outer query
    /// that reads <c>s.col</c> from the subquery then fails with <c>UNKNOWN_IDENTIFIER</c>.
    /// Write the alias of each column in a nested SELECT. EF Core makes these aliases unique: a
    /// subquery in FROM or JOIN and each operand of a set operation (also of a top-level one) get
    /// unique aliases, and a scalar, IN or EXISTS subquery has one column.
    /// The top-level SELECT keeps the default: it is read by position, its aliases can repeat,
    /// and ClickHouse refuses two expressions with the same alias.
    /// </summary>
    protected override Expression VisitProjection(ProjectionExpression projectionExpression)
    {
        if (_selectDepth <= 1 || projectionExpression.Alias.Length == 0)
            return base.VisitProjection(projectionExpression);

        Visit(projectionExpression.Expression);
        Sql.Append(AliasSeparator)
           .Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(projectionExpression.Alias));

        return projectionExpression;
    }

    protected override Expression VisitExtension(Expression extensionExpression)
        => extensionExpression switch
        {
            ClickHouseJsonPathExpression e => VisitJsonPath(e),
            ClickHouseJsonArrayIndexExpression e => VisitJsonArrayIndex(e),
            ClickHouseRowValueExpression e => VisitRowValue(e),
            ClickHouseArrayLambdaExpression e => VisitArrayLambda(e),
            ClickHouseArrayLambdaReferenceExpression e => VisitArrayLambdaReference(e),
            ScalarSubqueryExpression e when IsNonNullableZeroDefaultAggregateSubquery(e) => VisitNonNullableScalarSubquery(e),
            _ => base.VisitExtension(extensionExpression)
        };

    protected override Expression VisitSqlUnary(SqlUnaryExpression sqlUnaryExpression)
    {
        if (sqlUnaryExpression is
            {
                OperatorType: ExpressionType.Convert,
                Operand: ClickHouseJsonPathExpression or ClickHouseJsonArrayIndexExpression
            })
        {
            Sql.Append("CAST(");
            Visit(sqlUnaryExpression.Operand);
            Sql.Append(" AS ");

            var storeType = sqlUnaryExpression.TypeMapping?.StoreType ?? "String";
            Sql.Append(storeType);

            Sql.Append(")");

            return sqlUnaryExpression;
        }

        return base.VisitSqlUnary(sqlUnaryExpression);
    }

    private static bool IsNonNullableValueType(Type type)
        => type.IsValueType && Nullable.GetUnderlyingType(type) == null;

    /// <summary>
    /// Returns true when a scalar subquery projects an aggregate whose LINQ semantic for an
    /// empty input is "0" — specifically <c>Count</c>/<c>LongCount</c>/<c>Sum</c>, possibly
    /// wrapped in EF Core's <c>COALESCE(aggregate, 0)</c> pattern. Only these cases are safe
    /// to wrap with <c>ifNull(..., 0)</c>; other aggregates (Min/Max/Average) and non-aggregate
    /// projections (FirstOrDefault on DateTime, Guid, tuples, …) must NOT be wrapped,
    /// because (a) 0 is type-incorrect for non-numeric types and (b) "no row" ≠ "zero" for
    /// Min/Max/Average semantics.
    /// </summary>
    private static bool IsNonNullableZeroDefaultAggregateSubquery(ScalarSubqueryExpression expression)
    {
        if (!IsNonNullableValueType(expression.Type))
            return false;

        var projections = expression.Subquery.Projection;
        if (projections.Count != 1)
            return false;

        return IsZeroDefaultAggregate(projections[0].Expression);
    }

    private static bool IsZeroDefaultAggregate(SqlExpression expression)
    {
        if (expression is not SqlFunctionExpression fn)
            return false;

        if (IsCountOrSumName(fn.Name))
            return true;

        // EF Core wraps non-nullable numeric aggregates as COALESCE(aggregate, 0). ClickHouse's
        // scalar subquery still returns NULL for empty input despite the inner COALESCE, so we
        // still need the outer ifNull wrap.
        if (string.Equals(fn.Name, "COALESCE", StringComparison.OrdinalIgnoreCase)
            && fn.Arguments is { Count: > 0 } args)
        {
            return IsZeroDefaultAggregate(args[0]);
        }

        return false;
    }

    private static bool IsCountOrSumName(string name)
        => string.Equals(name, "COUNT", StringComparison.OrdinalIgnoreCase)
        || string.Equals(name, "SUM", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Writes an IN expression with a values parameter as <c>item IN {p:Array(T)}</c>: one array
    /// parameter for the whole collection. <see cref="ClickHouseSqlNullabilityProcessor"/> keeps the values
    /// parameter only for this translation; in other cases it expands the parameter, and the base
    /// implementation writes the list.
    /// </summary>
    protected override void GenerateIn(InExpression inExpression, bool negated)
    {
        if (inExpression.ValuesParameter is { } valuesParameter)
        {
            Visit(inExpression.Item);
            Sql.Append(negated ? " NOT IN " : " IN ");
            Visit(valuesParameter);
            return;
        }

        base.GenerateIn(inExpression, negated);
    }

    /// <summary>
    /// ClickHouse requires explicit ALL or DISTINCT for UNION
    /// (<c>union_default_mode</c> is empty by default, rejecting bare <c>UNION</c>).
    /// Always emit an explicit modifier for all set operations.
    /// </summary>
    protected override void GenerateSetOperation(SetOperationBase setOperation)
    {
        GenerateSetOperationOperand(setOperation, setOperation.Source1);
        Sql.AppendLine();

        var keyword = setOperation switch
        {
            ExceptExpression => "EXCEPT",
            IntersectExpression => "INTERSECT",
            UnionExpression => "UNION",
            _ => throw new InvalidOperationException(
                $"Unknown set operation type: {setOperation.GetType().Name}")
        };

        Sql.AppendLine(keyword + (setOperation.IsDistinct ? " DISTINCT" : " ALL"));
        GenerateSetOperationOperand(setOperation, setOperation.Source2);
    }

    protected override void GenerateLimitOffset(SelectExpression selectExpression)
    {
        switch (selectExpression)
        {
            case { Limit: not null, Offset: not null }:
                Sql.AppendLine().Append("LIMIT ");
                Visit(selectExpression.Limit);
                Sql.AppendLine().Append(" OFFSET ");
                Visit(selectExpression.Offset);
                break;

            case { Limit: not null }:
                Sql.AppendLine().Append("LIMIT ");
                Visit(selectExpression.Limit);
                break;

            case { Offset: not null }:
                Sql.AppendLine().Append("OFFSET ");
                Visit(selectExpression.Offset);
                break;
        }
    }

    protected override void GenerateTop(SelectExpression selectExpression)
    {
        // ClickHouse uses LIMIT, not TOP
    }

    /// <summary>
    /// ClickHouse accepts FINAL only after the alias: <c>FROM `t` AS `x` FINAL</c>.
    /// </summary>
    protected override Expression VisitTable(TableExpression tableExpression)
    {
        base.VisitTable(tableExpression);

        if (tableExpression.FindAnnotation(ClickHouseAnnotationNames.Final)?.Value is string finalTable
            && finalTable == tableExpression.Table.SchemaQualifiedName)
        {
            Sql.Append(" FINAL");
        }

        return tableExpression;
    }

    protected override Expression VisitSqlParameter(SqlParameterExpression sqlParameterExpression)
    {
        // EF Core gives a parameter that it uses with two type mappings a second Name (for example `ids0`),
        // with the same InvariantName. The InvariantName selects the value, and the Name is the name in the SQL.
        var parameterName = sqlParameterExpression.Name;

        if (_parameterNames.Add(parameterName))
        {
            Sql.AddParameter(
                sqlParameterExpression.InvariantName,
                Dependencies.SqlGenerationHelper.GenerateParameterName(parameterName),
                sqlParameterExpression.TypeMapping!,
                sqlParameterExpression.IsNullable);
        }

        var storeType = GetParameterStoreType(sqlParameterExpression.TypeMapping!);
        var helper = (ClickHouseSqlGenerationHelper)Dependencies.SqlGenerationHelper;
        Sql.Append(helper.GenerateParameterName(parameterName, storeType));

        return sqlParameterExpression;
    }

    /// <summary>
    /// The type of a query parameter. It is the store type of the mapping, but a
    /// <see cref="DateTimeOffset"/> always has the timezone <c>'UTC'</c>, also inside an <c>Array</c>,
    /// <c>Map</c> or <c>Tuple</c>. See <see cref="ClickHouseDateTimeOffsetTypeMapping.ParameterStoreType"/>.
    /// </summary>
    private static string GetParameterStoreType(RelationalTypeMapping mapping)
    {
        if (mapping is ClickHouseDateTimeOffsetTypeMapping dateTimeOffsetMapping)
            return dateTimeOffsetMapping.ParameterStoreType;

        var components = ClickHouseComponentConversion.GetComponents(mapping);
        var componentTypes = components.Select(GetParameterStoreType).ToList();
        if (componentTypes.SequenceEqual(components.Select(c => c.StoreType)))
            return mapping.StoreType;

        var arguments = string.Join(", ", componentTypes);
        return mapping switch
        {
            ClickHouseArrayTypeMapping => $"Array({arguments})",
            ClickHouseMapTypeMapping => $"Map({arguments})",
            ClickHouseTupleTypeMapping => $"Tuple({arguments})",
            _ => ClickHouseTypeMappingSource.IsNullableStoreType(arguments) ? arguments : $"Nullable({arguments})"
        };
    }

    /// <summary>
    /// ClickHouse <c>COUNT()</c> returns <c>UInt64</c>, which (a) is not a common supertype
    /// with <c>Int32</c> / <c>Int64</c> branches in set operations and (b) needs a signed
    /// type on the client side. Emit <c>CAST(COUNT(...) AS Int64)</c> — always Int64, even
    /// when EF expects <c>Int32</c>. Reasons:
    /// <list type="bullet">
    ///   <item><description>Int64 is wide enough to hold any realistic <c>COUNT</c>, so the server-side cast is lossless.</description></item>
    ///   <item><description>Int64 is a common supertype with any signed integer branch in a set operation.</description></item>
    ///   <item><description>When EF expects <c>Int32</c>, <see cref="ClickHouseInt32TypeMapping"/> materializes via <c>GetValue() + Convert.ToInt32</c>, which throws <see cref="OverflowException"/> above <see cref="int.MaxValue"/> — the overflow safety the old <c>Convert.ToInt32(UInt64)</c> path gave us is preserved. (A server-side <c>CAST(... AS Int32)</c> would instead silently truncate.)</description></item>
    /// </list>
    /// </summary>
    protected override Expression VisitSqlFunction(SqlFunctionExpression sqlFunctionExpression)
    {
        if (string.Equals(sqlFunctionExpression.Name, "COUNT", StringComparison.OrdinalIgnoreCase))
        {
            Sql.Append("CAST(");
            base.VisitSqlFunction(sqlFunctionExpression);
            Sql.Append(" AS Int64)");
            return sqlFunctionExpression;
        }

        return base.VisitSqlFunction(sqlFunctionExpression);
    }

    /// <summary>
    /// ClickHouse sorts NULLs last in ascending order and first in descending order,
    /// which is the opposite of .NET/SQL Server semantics (null &lt; non-null).
    /// Emit explicit <c>NULLS FIRST</c> / <c>NULLS LAST</c> for nullable expressions only.
    ///
    /// Skip non-nullable value types: ClickHouse treats <c>NaN</c> in float columns the
    /// same as <c>NULL</c> for ordering purposes, so adding <c>NULLS FIRST</c> on a
    /// non-nullable <c>double</c> column would move <c>NaN</c> to the front — a semantic
    /// change unrelated to the null-handling fix we're making for nullable columns.
    /// </summary>
    protected override Expression VisitOrdering(OrderingExpression orderingExpression)
    {
        var result = base.VisitOrdering(orderingExpression);

        if (IsNullable(orderingExpression.Expression))
            Sql.Append(orderingExpression.IsAscending ? " NULLS FIRST" : " NULLS LAST");

        return result;
    }

    private static bool IsNullable(SqlExpression expression)
    {
        var type = expression.Type;
        if (!type.IsValueType)
            return true;
        return Nullable.GetUnderlyingType(type) is not null;
    }

    protected override Expression VisitSqlBinary(SqlBinaryExpression sqlBinaryExpression)
    {
        if (sqlBinaryExpression.OperatorType == ExpressionType.Add
            && sqlBinaryExpression.Type == typeof(string))
        {
            Sql.Append("concat(");
            Visit(sqlBinaryExpression.Left);
            Sql.Append(", ");
            Visit(sqlBinaryExpression.Right);
            Sql.Append(")");
            return sqlBinaryExpression;
        }

        return base.VisitSqlBinary(sqlBinaryExpression);
    }

    /// <summary>
    /// ClickHouse returns NULL for scalar subqueries whose inner query produces no rows,
    /// even for aggregates like <c>COUNT</c> / <c>SUM</c> that return 0 in standard SQL.
    /// Wraps the non-nullable zero-default aggregate scalar-subquery shape with
    /// <c>ifNull(subquery, 0)</c>. The fallback literal 0 is only valid because the caller
    /// guarantees the inner projection is a COUNT or SUM (possibly inside an EF-emitted
    /// <c>COALESCE(..., 0)</c>) with a non-nullable numeric return type — see
    /// <see cref="IsNonNullableZeroDefaultAggregateSubquery"/>.
    /// </summary>
    protected virtual Expression VisitNonNullableScalarSubquery(ScalarSubqueryExpression expression)
    {
        Sql.Append("ifNull(");
        base.VisitExtension(expression);
        Sql.Append(", 0)");
        return expression;
    }

    /// <summary>
    /// ClickHouse does not accept SQL standard <c>VALUES (...)</c> as a subquery source.
    /// Emit each row as a separate <c>SELECT ... UNION ALL SELECT ...</c> instead.
    /// </summary>
    protected override void GenerateValues(ValuesExpression valuesExpression)
    {
        if (valuesExpression.RowValues is null)
            throw new InvalidOperationException(
                "ValuesExpression.RowValues is null; parameter-based VALUES expansion should run before SQL generation.");

        if (valuesExpression.RowValues.Count == 0)
            throw new InvalidOperationException(RelationalStrings.EmptyCollectionNotSupportedAsInlineQueryRoot);

        var rowValues = valuesExpression.RowValues;
        var columnNames = valuesExpression.ColumnNames;

        for (var i = 0; i < rowValues.Count; i++)
        {
            if (i > 0)
                Sql.AppendLine().Append("UNION ALL ");

            Sql.Append("SELECT ");
            var values = rowValues[i].Values;
            for (var j = 0; j < values.Count; j++)
            {
                if (j > 0)
                    Sql.Append(", ");
                Visit(values[j]);
                // Emit column aliases on every row; ClickHouse permits this and
                // it keeps the UNION ALL branches structurally identical.
                Sql.Append(AliasSeparator)
                   .Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(columnNames[j]));
            }
        }
    }

    protected virtual Expression VisitJsonPath(ClickHouseJsonPathExpression expression)
    {
        Visit(expression.Instance);

        Sql.Append(".");
        Sql.Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(expression.PropertyName));

        return expression;
    }

    protected virtual Expression VisitJsonArrayIndex(ClickHouseJsonArrayIndexExpression expression)
    {
        Visit(expression.Instance);
        Sql.Append("[");
        Sql.Append(expression.Index.ToString(CultureInfo.InvariantCulture));
        Sql.Append("]");

        return expression;
    }

    protected virtual Expression VisitRowValue(ClickHouseRowValueExpression rowValueExpression)
    {
        Sql.Append("(");
        var values = rowValueExpression.Values;
        for (var i = 0; i < values.Count; i++)
        {
            Visit(values[i]);
            if (i < values.Count - 1)
                Sql.Append(", ");
        }
        Sql.Append(")");
        return rowValueExpression;
    }

    protected virtual Expression VisitArrayLambda(ClickHouseArrayLambdaExpression lambdaExpression)
    {
        Visit(lambdaExpression.Parameter);
        Sql.Append(" -> ");
        Visit(lambdaExpression.Body);
        return lambdaExpression;
    }

    protected virtual Expression VisitArrayLambdaReference(ClickHouseArrayLambdaReferenceExpression referenceExpression)
    {
        Sql.Append(referenceExpression.Name);
        return referenceExpression;
    }
}
