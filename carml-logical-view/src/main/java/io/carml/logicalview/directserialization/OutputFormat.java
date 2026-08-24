package io.carml.logicalview.directserialization;

/**
 * The serialization the direct path would have to produce. Only line-based, context-free formats
 * can be produced by a {@code COPY TO} over a union of per-branch selects.
 */
public enum OutputFormat {
    NTRIPLES,
    NQUADS,

    /** Any format the direct path cannot produce, including every pretty-printing serialization. */
    OTHER
}
