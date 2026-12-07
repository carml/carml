package io.carml.logicalview.directserialization;

/**
 * Why a mapping, or a mapping set, cannot be serialized inside the database.
 *
 * <p>Each constant names one distinct cause, so a reason can be grepped for from a log line or a
 * plan report and lead to exactly one rule.
 */
public enum IneligibilityReason {

    /** The output is not a line-based N-Triples/N-Quads serialization. */
    UNSUPPORTED_OUTPUT_FORMAT,

    /** A row limit is set; the direct path has no per-mapping cursor to stop. */
    LIMIT_SET,

    /** A logical target is declared somewhere in the mapping, so output routing is not a single file. */
    LOGICAL_TARGET_DECLARED,

    /** A streaming join window is set, which has no equivalent in a single query. */
    JOIN_WINDOW_SET,

    /** An aggregating join collects parent values into list-valued fields, which no single line can carry. */
    AGGREGATING_JOIN_DECLARED,

    /** The deduplication strategy does not declare semantics the plan can express. */
    DEDUP_STRATEGY_UNSUPPORTED,

    /**
     * Exact deduplication drops iterations whose <em>key-field tuple</em> repeats, and index keys are
     * always in that tuple. A {@code SELECT DISTINCT} over rendered lines is a different operation —
     * it would also collapse two iterations that happen to render the same line.
     */
    EXACT_DEDUP_NOT_EXPRESSIBLE,

    /**
     * Global deduplication spans the whole mapping set, and the direct path plans one mapping at a
     * time.
     */
    GLOBAL_DEDUP_REQUIRED,

    /** A graph map is declared while the output format has no place to put a graph. */
    GRAPH_MAP_IN_TRIPLES_OUTPUT,

    /** The TriplesMap declares no subject map, so it produces no statements at all. */
    NO_SUBJECT_MAP,

    /** The subject map carries no expression, so every row gets a freshly generated blank node. */
    GENERATED_BLANK_NODE_SUBJECT,

    /** More than one subject map; the plan carries a single subject recipe. */
    MULTIPLE_SUBJECT_MAPS,

    /**
     * A predicate-object map declares more than one predicate map. The engine collects a row's
     * predicates into a {@code Set}, so two predicate maps rendering the same IRI for a row yield one
     * statement there and two identical lines here — a divergence that depends on the data.
     */
    MULTIPLE_PREDICATE_MAPS,

    /**
     * More than one graph map applies to a statement, counting both levels. Graph terms are collected
     * into a {@code Set} for the same reason predicates are, and a union of two graph maps that render
     * the same IRI would diverge per row.
     */
    MULTIPLE_GRAPH_MAPS,

    /**
     * An IRI-position object map carries a language map. The engine builds and evaluates it whatever the
     * term type is, and only then discards the result, so an invalid tag still aborts the mapping.
     */
    LANGUAGE_MAP_IN_IRI_POSITION,

    /**
     * An IRI-position object map carries a datatype map, which the engine evaluates before discovering
     * that the term type makes it irrelevant.
     */
    DATATYPE_MAP_IN_IRI_POSITION,

    /**
     * A referencing object map. Resolving it needs the RefObjectMap-to-prefix mapping that lives on
     * {@code ResolvedMapping} in {@code carml-engine}, which the planner deliberately does not
     * depend on. This is the first extension point to open.
     */
    REF_OBJECT_MAP_UNSUPPORTED,

    /** An FNML function produces the term. */
    FUNCTION_VALUED_TERM_MAP,

    /** The term map is gated by conditions, which are evaluated per row in Java. */
    CONDITIONAL_TERM_MAP,

    /** An {@code rml:gather} map builds an RDF collection or container. */
    GATHER_TERM_MAP,

    /** An inverse expression is declared. */
    INVERSE_EXPRESSION_DECLARED,

    /** {@code rml:UnsafeIRI}, whose serialization safety is checked at Java term construction only. */
    UNSAFE_IRI_TERM_TYPE,

    /** {@code rml:URI}, whose encoder differs from the IRI-safe one and is not modeled here. */
    URI_TERM_TYPE,

    /** A blank node built from data; the identifier munging is Java-side. */
    BLANK_NODE_TERM_TYPE,

    /** {@code rml:Literal} on a subject, predicate or graph map, which the engine refuses outright. */
    LITERAL_TERM_TYPE_IN_IRI_POSITION,

    /**
     * The language tag comes from the data. Language tags are validated at Java term construction and
     * an unvalidated one can close the literal and add statements, so this must not be relaxed.
     */
    DYNAMIC_LANGUAGE_MAP,

    /** A constant language map whose value is not a literal, which the engine refuses. */
    LANGUAGE_CONSTANT_NOT_LITERAL,

    /** A constant language tag the engine would refuse at term construction. */
    INVALID_CONSTANT_LANGUAGE_TAG,

    /** The datatype IRI comes from the data, with the same injection exposure as a dynamic language tag. */
    DYNAMIC_DATATYPE_MAP,

    /** A constant datatype map whose value is not an IRI, which the engine refuses. */
    DATATYPE_CONSTANT_NOT_IRI,

    /** A declared XSD datatype whose canonical lexical form is not the source string. */
    NON_CANONICAL_XSD_DATATYPE,

    /** {@code rdf:langString} declared without a language tag, which is not a well-formed literal. */
    LANG_STRING_WITHOUT_LANGUAGE_TAG,

    /** A field a recipe needs as a plain string carries a datatype of its own. */
    NON_VARCHAR_FIELD,

    /** A field a recipe needs as a plain string is unknown to the oracle. */
    UNKNOWN_FIELD_TYPE,

    /** A reference in an IRI position: its value reaches the IRI unencoded and unvalidated by SQL. */
    REFERENCE_IN_IRI_POSITION,

    /**
     * A template in an IRI position that does not render an absolute IRI for every row. The Java path
     * falls back to the base IRI for such a form; concatenation in SQL does not.
     */
    TEMPLATE_NOT_ABSOLUTE_IRI,

    /** A template with more expressions than the absolute-IRI proof enumerates. */
    TEMPLATE_TOO_MANY_EXPRESSIONS,

    /** A term-map constant whose RDF term type does not fit the position it sits in. */
    UNSUPPORTED_CONSTANT_TERM_TYPE,

    /** A constant literal whose language map or datatype map the engine applies to it. */
    CONSTANT_LITERAL_WITH_LANGUAGE_OR_DATATYPE_MAP,

    /** A term map with no constant, reference, template or function at all. */
    NO_TERM_EXPRESSION,

    /**
     * The mapping declares no classes and no predicate-object maps, so it would plan to no statements
     * at all. Refused rather than planned: a query that emits nothing is not a replacement for a
     * pipeline that emits nothing, and falling back costs nothing precisely because there is no output.
     */
    MAPPING_PRODUCES_NO_STATEMENTS
}
