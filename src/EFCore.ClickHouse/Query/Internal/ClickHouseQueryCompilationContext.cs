#pragma warning disable EF9100

using System.Linq.Expressions;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore.Query;

namespace ClickHouse.EntityFrameworkCore.Query.Internal;

public class ClickHouseQueryCompilationContext : RelationalQueryCompilationContext
{
    public override bool SupportsPrecompiledQuery => true;

    public ClickHouseQueryCompilationContext(
        QueryCompilationContextDependencies dependencies,
        RelationalQueryCompilationContextDependencies relationalDependencies,
        bool async,
        bool precompiling)
        : base(dependencies, relationalDependencies, async, precompiling: precompiling)
    {
    }

    public override Expression<Func<QueryContext, TResult>> CreateQueryExecutorExpression<TResult>(Expression query)
    {
        var previous = ClickHouseComponentConversion.IsPrecompiling.Value;
        if (IsPrecompiling)
            ClickHouseComponentConversion.IsPrecompiling.Value = true;

        try
        {
            return base.CreateQueryExecutorExpression<TResult>(query);
        }
        finally
        {
            ClickHouseComponentConversion.IsPrecompiling.Value = previous;
        }
    }
}
