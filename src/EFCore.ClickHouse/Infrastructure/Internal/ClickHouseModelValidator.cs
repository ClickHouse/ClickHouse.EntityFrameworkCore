using ClickHouse.EntityFrameworkCore.Extensions;
using ClickHouse.EntityFrameworkCore.Metadata.Internal;
using ClickHouse.EntityFrameworkCore.Storage.Internal;
using ClickHouse.EntityFrameworkCore.Storage.Internal.Mapping;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Logging;

namespace ClickHouse.EntityFrameworkCore.Infrastructure.Internal;

public class ClickHouseModelValidator : RelationalModelValidator
{
    public ClickHouseModelValidator(
        ModelValidatorDependencies dependencies,
        RelationalModelValidatorDependencies relationalDependencies)
        : base(dependencies, relationalDependencies)
    {
    }

    public override void Validate(IModel model, IDiagnosticsLogger<DbLoggerCategory.Model.Validation> logger)
    {
        base.Validate(model, logger);

        ValidateNoForeignKeys(model, logger);
        ValidateEngineConfiguration(model, logger);
        ValidateDateTimeOffsetTimezones(model);
    }

    /// <summary>
    /// Refuses a <see cref="DateTimeOffset"/> in a column whose timezone does not always have the offset
    /// zero, also inside an <c>Array</c>, <c>Map</c> or <c>Tuple</c>. For such a column, the driver returns
    /// a local time without its offset, so the provider cannot always find the instant.
    /// </summary>
    private static void ValidateDateTimeOffsetTimezones(IModel model)
    {
        foreach (var entityType in model.GetEntityTypes())
        {
            foreach (var property in entityType.GetFlattenedProperties())
            {
                if (property.FindTypeMapping() is not RelationalTypeMapping mapping
                    || FindUnsupportedTimezone(mapping) is not { } timezone)
                {
                    continue;
                }

                throw new InvalidOperationException(
                    $"The property '{property.DeclaringType.DisplayName()}.{property.Name}' contains a " +
                    $"DateTimeOffset, but its column type '{mapping.StoreType}' has the timezone '{timezone}'. " +
                    "The provider supports DateTimeOffset only in a column with the timezone 'UTC' or without a " +
                    "timezone. Change the timezone of the column to 'UTC', or map the property as DateTime.");
            }
        }
    }

    private static string? FindUnsupportedTimezone(RelationalTypeMapping mapping)
    {
        if (mapping is ClickHouseDateTimeOffsetTypeMapping)
        {
            var timezone = ClickHouseTypeMappingSource.ExtractTimezone(mapping.StoreType);
            return timezone is null or "UTC" or "Fixed/UTC+00:00:00" ? null : timezone;
        }

        return ClickHouseComponentConversion.GetComponents(mapping)
            .Select(FindUnsupportedTimezone)
            .FirstOrDefault(timezone => timezone is not null);
    }

    private static void ValidateNoForeignKeys(
        IModel model,
        IDiagnosticsLogger<DbLoggerCategory.Model.Validation> logger)
    {
        foreach (var entityType in model.GetEntityTypes())
        {
            var foreignKeys = entityType.GetForeignKeys().ToList();
            if (foreignKeys.Count > 0)
            {
                foreach (var fk in foreignKeys)
                {
                    logger.Logger.Log(
                        LogLevel.Warning,
                        "Entity type '{EntityType}' has a foreign key to '{PrincipalType}'. " +
                        "ClickHouse does not support foreign key constraints. " +
                        "The navigation will work in LINQ but has no database enforcement.",
                        entityType.DisplayName(),
                        fk.PrincipalEntityType.DisplayName());
                }
            }
        }
    }

    private static void ValidateEngineConfiguration(
        IModel model,
        IDiagnosticsLogger<DbLoggerCategory.Model.Validation> logger)
    {
        foreach (var entityType in model.GetEntityTypes())
        {
            if (entityType.IsOwned() || entityType.GetTableName() is null)
                continue;

            var engine = entityType.GetEngine();
            if (engine is null)
                continue;

            ValidateReplication(entityType, engine);

            // Log engines should not have ORDER BY/PARTITION BY
            if (engine is ClickHouseAnnotationNames.TinyLog
                or ClickHouseAnnotationNames.StripeLog
                or ClickHouseAnnotationNames.Log
                or ClickHouseAnnotationNames.Memory)
            {
                if (entityType.GetOrderBy() is not null)
                {
                    logger.Logger.Log(LogLevel.Warning,
                        "Entity type '{EntityType}' uses the '{Engine}' engine which does not support ORDER BY.",
                        entityType.DisplayName(), engine);
                }
            }

            // Validate CollapsingMergeTree sign column: must exist and be Int8
            if (engine is ClickHouseAnnotationNames.CollapsingMergeTree)
            {
                var sign = entityType.GetCollapsingMergeTreeSign();
                ValidateColumnReference(entityType, sign, "CollapsingMergeTree", "sign");
                ValidateColumnStoreType(entityType, sign, "Int8",
                    "CollapsingMergeTree", "sign");
            }

            // Validate VersionedCollapsingMergeTree: sign must be Int8, version must exist
            if (engine is ClickHouseAnnotationNames.VersionedCollapsingMergeTree)
            {
                var sign = entityType.GetVersionedCollapsingMergeTreeSign();
                ValidateColumnReference(entityType, sign, "VersionedCollapsingMergeTree", "sign");
                ValidateColumnStoreType(entityType, sign, "Int8",
                    "VersionedCollapsingMergeTree", "sign");

                ValidateColumnReference(entityType, entityType.GetVersionedCollapsingMergeTreeVersion(),
                    "VersionedCollapsingMergeTree", "version");
            }

            // Validate ReplacingMergeTree: version must exist, isDeleted must be UInt8
            if (engine is ClickHouseAnnotationNames.ReplacingMergeTree)
            {
                ValidateColumnReference(entityType, entityType.GetReplacingMergeTreeVersion(),
                    "ReplacingMergeTree", "version");

                var isDeleted = entityType.GetReplacingMergeTreeIsDeleted();
                ValidateColumnReference(entityType, isDeleted, "ReplacingMergeTree", "isDeleted");
                ValidateColumnStoreType(entityType, isDeleted, "UInt8",
                    "ReplacingMergeTree", "isDeleted");
            }

            // Validate SummingMergeTree columns exist
            if (engine is ClickHouseAnnotationNames.SummingMergeTree)
            {
                var columns = entityType.GetSummingMergeTreeColumns();
                if (columns is not null)
                {
                    foreach (var col in columns)
                    {
                        ValidateColumnReference(entityType, col, "SummingMergeTree", "sum column");
                    }
                }
            }
        }
    }

    private static void ValidateReplication(IEntityType entityType, string engine)
    {
        if (entityType.IsReplicated() && !ClickHouseEngines.IsMergeTreeFamily(engine))
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.DisplayName()}' is replicated, but the '{engine}' engine has no " +
                "Replicated variant. Only MergeTree family engines can be replicated.");
        }

        if ((entityType.GetReplicatedZooKeeperPath() is null) != (entityType.GetReplicatedReplicaName() is null))
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.DisplayName()}' sets only one of the ZooKeeper path and the replica name " +
                "of its Replicated engine. Set both, or set neither to use the server defaults.");
        }
    }

    private static void ValidateColumnReference(
        IEntityType entityType, string? columnName, string engineName, string parameterName)
    {
        if (columnName is not null && !HasPropertyWithColumn(entityType, columnName))
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.DisplayName()}' uses {engineName} with {parameterName} column " +
                $"'{columnName}' which does not match any mapped property.");
        }
    }

    private static void ValidateColumnStoreType(
        IEntityType entityType, string? columnName, string requiredStoreType,
        string engineName, string parameterName)
    {
        if (columnName is null)
            return;

        var property = FindPropertyByColumn(entityType, columnName);
        if (property is null)
            return; // existence check is handled by ValidateColumnReference

        var storeType = (property.FindTypeMapping() as RelationalTypeMapping)?.StoreType
            ?? property.GetColumnType();
        if (storeType is not null
            && !storeType.Equals(requiredStoreType, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.DisplayName()}' uses {engineName} with {parameterName} column " +
                $"'{columnName}' which must have store type {requiredStoreType}, " +
                $"but the resolved type is '{storeType}'.");
        }
    }

    private static IProperty? FindPropertyByColumn(IEntityType entityType, string columnName)
        => entityType.GetProperties().FirstOrDefault(p =>
            string.Equals(p.GetColumnName(), columnName, StringComparison.Ordinal)
            || string.Equals(p.Name, columnName, StringComparison.Ordinal));

    private static bool HasPropertyWithColumn(IEntityType entityType, string columnName)
        => entityType.GetProperties().Any(p =>
            string.Equals(p.GetColumnName(), columnName, StringComparison.Ordinal)
            || string.Equals(p.Name, columnName, StringComparison.Ordinal));
}
