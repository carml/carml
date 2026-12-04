package io.carml.logicalview.sql;

/**
 * Opaque marker for provider-specific schema metadata. Producers return concrete implementations
 * carrying whatever  metadata they need to disambiguate per-row column descriptors;
 * the generic evaluator threads the value through unchanged. The default is
 * {@link DatabaseSchemas#EMPTY}.
 */
public interface DatabaseSchema {}
