package io.carml.logicalview.directserialization;

/**
 * What a view field's values are, as far as lexical form is concerned.
 */
public enum FieldKind {

    /**
     * A single-valued string column. Its values reach a term unchanged: no natural datatype is
     * resolved for it, so nothing canonicalizes them.
     */
    VARCHAR,

    /**
     * A column carrying a datatype of its own. Its values acquire a natural datatype, and a natural
     * datatype means canonicalization, which SQL cannot generally reproduce.
     */
    TYPED,

    /** The oracle cannot say. Treated as {@link #TYPED} would be: never eligible. */
    UNKNOWN
}
