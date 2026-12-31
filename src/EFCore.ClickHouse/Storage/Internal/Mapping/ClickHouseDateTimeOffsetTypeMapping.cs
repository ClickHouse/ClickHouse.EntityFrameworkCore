using System.Data.Common;
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;

/// <summary>
/// Maps <see cref="DateTimeOffset"/> to <c>DateTime64</c> or <c>DateTime</c>. ClickHouse stores an
/// instant and no offset, so a value comes back as the same instant with the offset <c>+00:00</c>.
/// </summary>
/// <remarks>
/// <para>
/// The column has the timezone <c>'UTC'</c> or no timezone. For another timezone, the driver returns a
/// local time without its offset, and the instant is not always known. <c>ClickHouseModelValidator</c>
/// refuses such a column.
/// </para>
/// <para>
/// There is no value converter: the driver accepts a <see cref="DateTimeOffset"/> as a query parameter
/// and in a bulk insert, and writes the correct instant.
/// </para>
/// </remarks>
public class ClickHouseDateTimeOffsetTypeMapping : RelationalTypeMapping
{
    /// <summary>
    /// Precision 7 is one .NET tick (100 ns), so a value does not lose digits. It also holds all
    /// <see cref="DateTimeOffset"/> values.
    /// </summary>
    public const int DefaultPrecision = 7;

    private static readonly MethodInfo GetValueMethod =
        typeof(DbDataReader).GetRuntimeMethod(nameof(DbDataReader.GetValue), [typeof(int)])!;

    private static readonly ConstructorInfo DateTimeOffsetConstructor =
        typeof(DateTimeOffset).GetConstructor([typeof(DateTime), typeof(TimeSpan)])!;

    /// <summary>Creates a mapping for <c>DateTime64(precision, 'UTC')</c>.</summary>
    public ClickHouseDateTimeOffsetTypeMapping(int precision = DefaultPrecision)
        : this($"DateTime64({precision}, 'UTC')", precision)
    {
    }

    /// <param name="storeType">The store type of the column.</param>
    /// <param name="precision">
    /// The precision of a <c>DateTime64</c> store type, or <see langword="null"/> for <c>DateTime</c>.
    /// </param>
    public ClickHouseDateTimeOffsetTypeMapping(string storeType, int? precision)
        : base(
            new RelationalTypeMappingParameters(
                new CoreTypeMappingParameters(typeof(DateTimeOffset)),
                storeType,
                StoreTypePostfix.None,
                System.Data.DbType.DateTimeOffset,
                precision: precision))
    {
    }

    protected ClickHouseDateTimeOffsetTypeMapping(RelationalTypeMappingParameters parameters)
        : base(parameters)
    {
    }

    protected override RelationalTypeMapping Clone(RelationalTypeMappingParameters parameters)
        => new ClickHouseDateTimeOffsetTypeMapping(parameters);

    /// <summary>
    /// The type of a query parameter that has this mapping. It always has the timezone <c>'UTC'</c>. The
    /// driver sends the UTC time, and the server reads a parameter of a type without a timezone in
    /// <c>session_timezone</c>.
    /// </summary>
    internal string ParameterStoreType
    {
        get
        {
            var utcType = Precision is { } precision ? $"DateTime64({precision}, 'UTC')" : "DateTime('UTC')";

            // Nullable can be inside LowCardinality or SimpleAggregateFunction.
            return StoreType.Contains("Nullable", StringComparison.OrdinalIgnoreCase) ? $"Nullable({utcType})" : utcType;
        }
    }

    /// <summary>
    /// The first and the last value that the store type holds. <c>DateTime64(P)</c> is an Int64 count of
    /// 10^-P seconds from 1970, and <c>DateTime</c> is a UInt32 count of seconds.
    /// </summary>
    private (DateTimeOffset First, DateTimeOffset Last) GetRange() => Precision switch
    {
        // The driver drops the fraction of a second, so all of the last second fits.
        null => (DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch.AddSeconds(uint.MaxValue + 1L).AddTicks(-1)),
        8 => (DateTimeOffset.MinValue, DateTimeOffset.UnixEpoch.AddTicks(long.MaxValue / 10)),
        9 => (DateTimeOffset.UnixEpoch.AddTicks(long.MinValue / 100), DateTimeOffset.UnixEpoch.AddTicks(long.MaxValue / 100)),
        _ => (DateTimeOffset.MinValue, DateTimeOffset.MaxValue)
    };

    /// <summary>Whether the store type holds all <see cref="DateTimeOffset"/> values.</summary>
    internal bool HoldsAllValues => GetRange() == (DateTimeOffset.MinValue, DateTimeOffset.MaxValue);

    /// <summary>
    /// Throws when the store type does not hold <paramref name="value"/>. The driver does not report such
    /// a value for <c>DateTime64</c>: the count wraps, and the row gets a different date.
    /// </summary>
    /// <param name="value">The value to write.</param>
    /// <param name="columnName">The name of the column for the message, if the value is for a column.</param>
    internal void CheckRange(DateTimeOffset value, string? columnName = null)
    {
        var (first, last) = GetRange();
        if (value >= first && value <= last)
            return;

        throw new InvalidOperationException(
            $"The DateTimeOffset value '{value:O}'{(columnName is null ? "" : $" for the column '{columnName}'")} "
            + $"is outside the range of the store type '{StoreType}', which is '{first:O}' to '{last:O}'. "
            + $"DateTime64 with a precision of {DefaultPrecision} or less holds all DateTimeOffset values.");
    }

    // The driver returns a DateTime. GetFieldValue<DateTimeOffset> throws InvalidCastException.
    public override MethodInfo GetDataReaderMethod()
        => GetValueMethod;

    // The DateTime is a UTC time. Its Kind is Utc for a column with a timezone, and Unspecified for a
    // column without one. The constructor accepts both with the offset zero.
    public override Expression CustomizeDataReaderExpression(Expression expression)
        => Expression.New(
            DateTimeOffsetConstructor,
            Expression.Convert(expression, typeof(DateTime)),
            Expression.Default(typeof(TimeSpan)));

    // A typed literal is the same instant for each column and each session_timezone. ClickHouse before
    // 26.5 cannot parse a string that contains an offset.
    protected override string GenerateNonNullSqlLiteral(object value)
    {
        var dateTimeOffset = (DateTimeOffset)value;
        CheckRange(dateTimeOffset);

        // .NET has at most 7 fractional digits.
        var format = Precision is null or 0
            ? "yyyy-MM-dd HH:mm:ss"
            : "yyyy-MM-dd HH:mm:ss." + new string('f', Math.Min(Precision.Value, DefaultPrecision));
        var utc = dateTimeOffset.UtcDateTime.ToString(format, CultureInfo.InvariantCulture);

        return Precision is { } precision
            ? $"toDateTime64('{utc}', {precision}, 'UTC')"
            : $"toDateTime('{utc}', 'UTC')";
    }
}
