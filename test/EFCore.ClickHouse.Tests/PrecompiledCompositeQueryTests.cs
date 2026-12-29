using System.Diagnostics;
using Xunit;

namespace EFCore.ClickHouse.Tests;

/// <summary>
/// Precompiled queries that materialize converting composite columns. Generation succeeding is not
/// enough: the generated source has to compile, and the intercepted queries have to return the same
/// values as the normal runtime pipeline.
/// </summary>
public class PrecompiledCompositeQueryTests : IClassFixture<PrecompiledCompositeQueryFixture>
{
    private readonly PrecompiledCompositeQueryFixture _fixture;

    public PrecompiledCompositeQueryTests(PrecompiledCompositeQueryFixture fixture)
        => _fixture = fixture;

    [Fact]
    public void Generated_composite_queries_compile()
    {
        Assert.True(File.Exists(_fixture.GeneratedSourcePath), _fixture.GeneratedSourcePath);
        var source = File.ReadAllText(_fixture.GeneratedSourcePath);
        Assert.Contains("ClickHouseCompositeMaterialization.ConvertArray", source);
        Assert.Contains("ClickHouseCompositeMaterialization.ConvertMap", source);
        Assert.Contains("ClickHouseCompositeMaterialization.ConvertTuple", source);
        Assert.DoesNotContain("ConvertToDateTimeOffset(component,", source);
    }

    [Fact]
    public async Task Generated_composite_queries_match_runtime_results()
    {
        var connectionString = await SharedContainer.GetConnectionStringAsync();
        await PrecompiledCompositeQueryFixture.SeedAsync(connectionString);

        var startInfo = new ProcessStartInfo
        {
            FileName = "dotnet",
            Arguments = $"exec \"{_fixture.DesignSmokeAssemblyPath}\" --run-precompiled",
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        startInfo.Environment["CLICKHOUSE_CONNECTION_STRING"] = connectionString;

        using var process = Process.Start(startInfo)!;
        var stdout = await process.StandardOutput.ReadToEndAsync();
        var stderr = await process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();

        Assert.True(
            process.ExitCode == 0,
            $"Precompiled composite queries failed with exit code {process.ExitCode}.{Environment.NewLine}{stdout}{Environment.NewLine}{stderr}");
        Assert.Contains("Precompiled composite queries matched the seed row.", stdout);
    }
}

public class PrecompiledCompositeQueryFixture : IAsyncLifetime
{
    public string RepoRoot { get; } = FindRepoRoot();
    public string GeneratedSourcePath { get; private set; } = string.Empty;
    public string DesignSmokeAssemblyPath { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        var generatedDir = Path.Combine(RepoRoot, "test", "EFCore.ClickHouse.DesignSmoke", "Generated");
        if (Directory.Exists(generatedDir))
            Directory.Delete(generatedDir, recursive: true);

        var optimize = await RunDotnetEfOptimizeAsync("SmokeDbContext", generatedDir);
        Assert.True(optimize.ExitCode == 0, optimize.Output);

        var configuration = DetectConfiguration();
        var build = await RunProcessAsync(
            "dotnet",
            $"build \"{Path.Combine(RepoRoot, "test", "EFCore.ClickHouse.DesignSmoke", "EFCore.ClickHouse.DesignSmoke.csproj")}\" -c {configuration} --nologo",
            RepoRoot);
        Assert.True(build.ExitCode == 0, build.Output);

        GeneratedSourcePath = Path.Combine(generatedDir, "SmokeQueries.EFInterceptors.SmokeDbContext.cs");
        DesignSmokeAssemblyPath = Path.Combine(
            RepoRoot,
            "test",
            "EFCore.ClickHouse.DesignSmoke",
            "bin",
            configuration,
            "net10.0",
            "EFCore.ClickHouse.DesignSmoke.dll");
    }

    public Task DisposeAsync() => Task.CompletedTask;

    internal static async Task<(int ExitCode, string Output)> RunDotnetEfOptimizeAsync(string context, string outputDir)
    {
        var repoRoot = FindRepoRoot();
        if (Directory.Exists(outputDir))
            Directory.Delete(outputDir, recursive: true);

        var configuration = DetectConfiguration();
        return await RunProcessAsync(
            "dotnet",
            "ef dbcontext optimize --precompile-queries --no-scaffold"
            + $" --project \"{Path.Combine(repoRoot, "test", "EFCore.ClickHouse.DesignSmoke", "EFCore.ClickHouse.DesignSmoke.csproj")}\""
            + $" --output-dir \"{outputDir}\""
            + $" --context {context}"
            + $" --configuration {configuration}",
            repoRoot);
    }

    internal static async Task SeedAsync(string connectionString)
    {
        using var connection = new global::ClickHouse.Driver.ADO.ClickHouseConnection(connectionString);
        await connection.OpenAsync();

        using var create = connection.CreateCommand();
        create.CommandText = """
            CREATE TABLE composite_events (
                Id Int64,
                Timestamps Array(DateTime64(7, 'UTC')),
                Dates Array(Date32),
                NullableTimestamps Array(Nullable(DateTime64(7, 'UTC'))),
                ByName Map(String, DateTime64(7, 'UTC')),
                Pair Tuple(DateTime64(7, 'UTC'), Int32),
                NestedTimestamps Array(Array(DateTime64(7, 'UTC'))),
                Colours Array(Enum8('Red' = 1, 'Green' = 2, 'Blue' = 3))
            ) ENGINE = Memory
            """;
        await create.ExecuteNonQueryAsync();

        using var insert = connection.CreateCommand();
        insert.CommandText = """
            INSERT INTO composite_events VALUES (
                1,
                ['2026-01-15 05:00:00.0000000', '2026-01-16 05:00:00.0000000'],
                ['2026-01-15', '2026-02-20'],
                ['2026-01-15 05:00:00.0000000', NULL],
                {'start': '2026-01-15 05:00:00.0000000'},
                ('2026-01-15 05:00:00.0000000', 42),
                [['2026-01-15 05:00:00.0000000'], ['2026-01-17 05:00:00.0000000']],
                ['Red', 'Blue']
            )
            """;
        await insert.ExecuteNonQueryAsync();
    }

    private static string DetectConfiguration()
        => AppContext.BaseDirectory.Contains($"{Path.DirectorySeparatorChar}Release{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
            ? "Release"
            : "Debug";

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ClickHouse.EntityFrameworkCore.sln")))
                return directory.FullName;
            directory = directory.Parent;
        }

        throw new InvalidOperationException("Could not find the repository root from the test output directory.");
    }

    private static async Task<(int ExitCode, string Output)> RunProcessAsync(string fileName, string arguments, string workingDirectory)
    {
        var startInfo = new ProcessStartInfo
        {
            FileName = fileName,
            Arguments = arguments,
            WorkingDirectory = workingDirectory,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };

        using var process = Process.Start(startInfo)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await stdout + await stderr);
    }
}
