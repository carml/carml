package io.carml.logicalview.sql.mysql;

import io.carml.logicalview.sql.DatabaseSchema;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * MySQL-specific schema metadata: the set of column names that are unambiguously boolean
 * across the schema. Names are normalized to lowercase on store and lookup so mappings can
 * reference columns regardless of the casing the database reports.
 */
public final class MySqlSchema implements DatabaseSchema {

    private static final MySqlSchema EMPTY_SCHEMA = new MySqlSchema(Set.of());

    private final Set<String> booleanColumnNames;

    private MySqlSchema(Set<String> booleanColumnNames) {
        this.booleanColumnNames = Set.copyOf(booleanColumnNames);
    }

    public static MySqlSchema empty() {
        return EMPTY_SCHEMA;
    }

    public static MySqlSchema ofBooleanColumns(Set<String> booleanColumnNames) {
        if (booleanColumnNames == null || booleanColumnNames.isEmpty()) {
            return EMPTY_SCHEMA;
        }
        var normalized = new HashSet<String>(booleanColumnNames.size());
        for (var name : booleanColumnNames) {
            if (name != null) {
                normalized.add(name.toLowerCase(Locale.ROOT));
            }
        }
        return normalized.isEmpty() ? EMPTY_SCHEMA : new MySqlSchema(normalized);
    }

    /** Case-insensitive lookup; both stored names and the argument are lowercased. */
    public boolean isBooleanColumn(String columnName) {
        return columnName != null && booleanColumnNames.contains(columnName.toLowerCase(Locale.ROOT));
    }
}
