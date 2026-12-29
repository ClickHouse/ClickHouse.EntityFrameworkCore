using Microsoft.EntityFrameworkCore;

namespace EFCore.ClickHouse.DesignSmoke;

public static class SmokeQueries
{
    public static async Task<List<CompositeEvent>> GetCompositeEvents()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.ToListAsync();
    }

    public static async Task<List<DateTimeOffset[]>> GetTimestamps()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.Select(e => e.Timestamps).ToListAsync();
    }

    public static async Task<List<DateOnly[]>> GetDates()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.Select(e => e.Dates).ToListAsync();
    }

    public static async Task<List<Dictionary<string, DateTimeOffset>>> GetMaps()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.Select(e => e.ByName).ToListAsync();
    }

    public static async Task<List<DateTimeOffset[][]>> GetNestedTimestamps()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.Select(e => e.NestedTimestamps).ToListAsync();
    }

    public static async Task<List<SmokeColour[]>> GetColours()
    {
        await using var ctx = new SmokeDbContextFactory().CreateDbContext([]);
        return await ctx.CompositeEvents.Select(e => e.Colours).ToListAsync();
    }

    /// <summary>
    /// Executes the precompiled composite queries and checks that they round-trip the seed row.
    /// Invoked by the provider tests after query precompilation.
    /// </summary>
    public static async Task RunAndAssertAsync()
    {
        var instant = new DateTimeOffset(2026, 1, 15, 5, 0, 0, TimeSpan.Zero);
        var events = await GetCompositeEvents();
        var row = AssertSingle(events);

        AssertEqual(row.Id, 1L);
        AssertSequence(row.Timestamps, [instant, instant.AddDays(1)]);
        AssertSequence(row.Dates, [new DateOnly(2026, 1, 15), new DateOnly(2026, 2, 20)]);
        AssertSequence(row.NullableTimestamps, [instant, null]);
        AssertEqual(row.ByName["start"], instant);
        AssertEqual(row.Pair.When, instant);
        AssertEqual(row.Pair.Count, 42);
        AssertEqual(row.NestedTimestamps.Length, 2);
        AssertSequence(row.NestedTimestamps[0], [instant]);
        AssertSequence(row.NestedTimestamps[1], [instant.AddDays(2)]);
        AssertSequence(row.Colours, [SmokeColour.Red, SmokeColour.Blue]);

        AssertSequence((await GetTimestamps()).Single(), row.Timestamps);
        AssertSequence((await GetDates()).Single(), row.Dates);
        AssertEqual((await GetMaps()).Single()["start"], instant);
        AssertEqual((await GetNestedTimestamps()).Single().Length, 2);
        AssertSequence((await GetColours()).Single(), row.Colours);
    }

    private static CompositeEvent AssertSingle(List<CompositeEvent> events)
    {
        if (events.Count != 1)
            throw new InvalidOperationException($"Expected 1 composite event, got {events.Count}.");
        return events[0];
    }

    private static void AssertEqual<T>(T actual, T expected)
    {
        if (!EqualityComparer<T>.Default.Equals(actual, expected))
            throw new InvalidOperationException($"Expected {expected}, got {actual}.");
    }

    private static void AssertSequence<T>(IReadOnlyList<T> actual, IReadOnlyList<T> expected)
    {
        if (actual.Count != expected.Count)
            throw new InvalidOperationException($"Expected {expected.Count} values, got {actual.Count}.");

        for (var i = 0; i < actual.Count; i++)
            AssertEqual(actual[i], expected[i]);
    }
}
