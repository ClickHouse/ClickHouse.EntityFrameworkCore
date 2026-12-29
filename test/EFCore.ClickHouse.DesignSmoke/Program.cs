// Minimal entry point required for dotnet-ef to discover the design-time factory.
if (args.Contains("--run-precompiled", StringComparer.Ordinal))
{
    await EFCore.ClickHouse.DesignSmoke.SmokeQueries.RunAndAssertAsync();
    Console.WriteLine("Precompiled composite queries matched the seed row.");
    return;
}

Console.WriteLine("This project is used for dotnet-ef CLI smoke testing only.");
