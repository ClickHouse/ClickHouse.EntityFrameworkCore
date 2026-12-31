using System.Collections;
using System.Runtime.CompilerServices;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore.Storage;

namespace ClickHouse.EntityFrameworkCore.Storage.Internal;

/// <summary>
/// Checks the range of each <see cref="DateTimeOffset"/> that <c>SaveChanges</c> or
/// <c>BulkInsertAsync</c> writes, also inside an <c>Array</c>, <c>Map</c> or <c>Tuple</c>. Both give the
/// values to the driver without the type mapping, so the mapping cannot check them itself.
/// </summary>
internal static class ClickHouseWriteValidation
{
    public static void Validate(RelationalTypeMapping mapping, object? value, string columnName)
    {
        if (!NeedsCheck(mapping))
            return;

        switch (mapping)
        {
            case ClickHouseDateTimeOffsetTypeMapping dateTimeOffsetMapping when value is DateTimeOffset dateTimeOffset:
                dateTimeOffsetMapping.CheckRange(dateTimeOffset, columnName);
                break;

            case ClickHouseNullableElementMapping nullable:
                Validate(nullable.Inner, value, columnName);
                break;

            case ClickHouseArrayTypeMapping array when value is IEnumerable elements:
                foreach (var element in elements)
                    Validate(array.ElementMapping, element, columnName);
                break;

            case ClickHouseMapTypeMapping map when value is IDictionary entries:
                foreach (DictionaryEntry entry in entries)
                {
                    Validate(map.KeyMapping, entry.Key, columnName);
                    Validate(map.ValueMapping, entry.Value, columnName);
                }
                break;

            case ClickHouseTupleTypeMapping tuple when value is ITuple items:
                for (var i = 0; i < items.Length; i++)
                    Validate(tuple.ElementMappings[i], items[i], columnName);
                break;
        }
    }

    private static bool NeedsCheck(RelationalTypeMapping mapping)
        => mapping is ClickHouseDateTimeOffsetTypeMapping { HoldsAllValues: false }
           || ClickHouseComponentConversion.GetComponents(mapping).Any(NeedsCheck);
}
