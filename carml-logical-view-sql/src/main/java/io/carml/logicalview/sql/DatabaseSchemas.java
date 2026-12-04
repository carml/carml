package io.carml.logicalview.sql;

/** Static factory and helpers for {@link DatabaseSchema}. */
public final class DatabaseSchemas {

    /** The canonical empty schema; producers and the SPI default fall back to this. */
    public static final DatabaseSchema EMPTY = new DatabaseSchema() {};

    private DatabaseSchemas() {}
}
