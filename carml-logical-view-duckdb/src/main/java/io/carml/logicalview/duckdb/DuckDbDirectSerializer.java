package io.carml.logicalview.duckdb;

import static org.jooq.impl.DSL.field;
import static org.jooq.impl.DSL.inline;
import static org.jooq.impl.DSL.name;
import static org.jooq.impl.DSL.sql;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;

/**
 * Serializes RDF statements directly from DuckDB result tables to N-Triples or N-Quads files using
 * DuckDB's native {@code COPY TO} statement, completely bypassing Java {@code Statement} object
 * allocation.
 *
 * <p>This class builds a SQL query that performs all RDF serialization logic (term formatting,
 * escaping, angle bracket wrapping) entirely within DuckDB's query engine, then writes the result
 * directly to an output file via {@code COPY TO}. DuckDB's native C++ serializer handles the file
 * I/O.
 *
 * <p>The input is a SQL <em>query</em> — a bare table name is not accepted, since the query is
 * wrapped in parentheses as a derived table. It must produce the following columns:
 *
 * <ul>
 *   <li>{@code subject} (String) — the subject IRI or blank node identifier
 *   <li>{@code subject_type} (String) — {@code 'IRI'} or {@code 'BNODE'}
 *   <li>{@code predicate} (String) — the predicate IRI
 *   <li>{@code object} (String) — the object value (IRI, literal, or blank node identifier)
 *   <li>{@code object_type} (String) — {@code 'IRI'}, {@code 'LITERAL'}, or {@code 'BNODE'}
 *   <li>{@code object_lang} (String, nullable) — language tag for language-tagged literals
 *   <li>{@code object_datatype} (String, nullable) — datatype IRI for typed literals
 *   <li>{@code graph} (String, nullable) — named graph IRI or blank node identifier (N-Quads only)
 *   <li>{@code graph_type} (String) — {@code 'IRI'} or {@code 'BNODE'}; read for N-Quads only
 * </ul>
 *
 * <p><strong>How subject and graph term types are decided.</strong> Both positions accept an IRI or
 * a blank node, and their term-type column says which: {@code 'BNODE'} writes the value verbatim,
 * anything else — including {@code NULL} — wraps it in angle brackets. A blank node's {@code _:}
 * prefix belongs to the value itself. Blank node objects are identified by {@code object_type} and
 * carry their prefix the same way. Omitting a term-type column is not a supported mode: the query
 * fails at bind time with a column-not-found error naming the column. A term-type column holding the
 * <em>wrong</em> value is not detectable at all — {@code subject_type = 'IRI'} on a value of
 * {@code _:b0} writes {@code <_:b0>}, which no parser accepts — so a caller producing these columns
 * owes the term type, not a guess at it.
 *
 * <p><strong>Escaping.</strong> Literal values are escaped for the full N-Triples grammar: {@code
 * &#92;}, {@code "}, and the control characters the grammar forbids raw — U+0000–U+001F and U+007F.
 * Those with a dedicated {@code ECHAR} ({@code &#92;b &#92;t &#92;n &#92;f &#92;r}) use it; the rest
 * become {@code &#92;u00XX}. Rows containing none of the rarer control characters pay only a five-way
 * replacement, so the common case stays cheap.
 *
 * <p><strong>Only the literal value is escaped.</strong> {@code object_lang},
 * {@code object_datatype} and every IRI are spliced in verbatim, exactly as the Java encoder does,
 * so a language tag ending the statement early would inject a second one. Term construction is what
 * prevents that ({@code io.carml.util.RdfValues#isValidLanguageTag} and
 * {@code #isIriSerializationSafe}); a caller filling these columns from anything but validated terms
 * owes the same check.
 *
 * <p>The output is UTF-8 (DuckDB's default for COPY TO), as N-Triples requires. Note that this
 * differs from the Java encoder ({@code io.carml.output.NTriplesTermEncoder}) in one respect: it
 * writes non-ASCII characters as raw UTF-8 where the Java encoder escapes them to {@code
 * &#92;uXXXX}. Both forms are legal N-Triples and denote the same term, so the two paths are
 * equivalent as RDF and byte-identical only for all-ASCII literals.
 *
 * <p><strong>Row count:</strong> The returned count is what {@code COPY TO} itself reports, taken as a
 * {@code long}, so the result query is executed exactly once and the number cannot disagree with the
 * file. It counts <em>rows copied</em>, which is the number of statements only while no row leaves a
 * term {@code NULL}: SQL {@code ||} propagates NULL, so such a row collapses to a counted blank line.
 * Excluding those rows is the producer's job.
 *
 * <p><strong>Thread safety:</strong> This class is stateless and all methods are static. However,
 * the provided {@link Connection} must not be shared with concurrent callers, as DuckDB JDBC
 * connections are single-threaded.
 *
 * @see <a href="https://www.w3.org/TR/n-triples/">W3C N-Triples specification</a>
 * @see <a href="https://www.w3.org/TR/n-quads/">W3C N-Quads specification</a>
 */
@SuppressWarnings("UnstableApiUsage")
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DuckDbDirectSerializer {

    /**
     * Column name for the subject IRI or blank node identifier. Blank node subjects carry the
     * {@code _:} prefix (e.g., {@code _:b0}).
     */
    public static final String SUBJECT_COL = "subject";

    /** Column name for the subject term type ({@code 'IRI'} or {@code 'BNODE'}). Required. */
    public static final String SUBJECT_TYPE_COL = "subject_type";

    /** Column name for the predicate IRI. */
    public static final String PREDICATE_COL = "predicate";

    /** Column name for the object value. */
    public static final String OBJECT_COL = "object";

    /** Column name for the object type ({@code 'IRI'}, {@code 'LITERAL'}, or {@code 'BNODE'}). */
    public static final String OBJECT_TYPE_COL = "object_type";

    /** Column name for the language tag (nullable). */
    public static final String OBJECT_LANG_COL = "object_lang";

    /** Column name for the datatype IRI (nullable). */
    public static final String OBJECT_DATATYPE_COL = "object_datatype";

    /** Column name for the named graph IRI (nullable, used only for N-Quads). */
    public static final String GRAPH_COL = "graph";

    /**
     * Column name for the graph term type ({@code 'IRI'} or {@code 'BNODE'}). The graph position
     * accepts a blank node just as the subject position does, and is discriminated the same way. Read
     * for N-Quads output only.
     */
    public static final String GRAPH_TYPE_COL = "graph_type";

    static final String FORMAT_NTRIPLES = "nt";

    static final String FORMAT_NQUADS = "nq";

    /** The term-type tokens the contract columns carry. Shared with the producer of those columns. */
    static final String TERM_TYPE_IRI = "IRI";

    static final String TERM_TYPE_BNODE = "BNODE";

    static final String TERM_TYPE_LITERAL = "LITERAL";

    private static final DSLContext CTX = DSL.using(SQLDialect.DUCKDB);

    /**
     * One N-Triples escape: the code point that may not appear raw in a literal, and the text that
     * replaces it.
     */
    private record Escape(int codePoint, String replacement) {}

    /**
     * The escapes every row pays for. Order is load-bearing: the backslash rule must run first, or it
     * would double the backslashes the later rules introduce.
     */
    private static final List<Escape> BASIC_ESCAPES = List.of(
            new Escape('\\', "\\\\"),
            new Escape('"', "\\\""),
            new Escape('\t', "\\t"),
            new Escape('\n', "\\n"),
            new Escape('\r', "\\r"));

    /**
     * The control characters N-Triples also forbids raw, escaped only on rows that contain one. Kept
     * apart from {@link #BASIC_ESCAPES} because these are rare enough that making every row walk 30
     * more replacements would be a poor trade; {@link #EXTENDED_ESCAPE_GUARD} is what decides.
     */
    private static final List<Escape> EXTENDED_ESCAPES = extendedEscapes();

    /**
     * Matches a string iff it holds at least one character from {@link #EXTENDED_ESCAPES}. Derived
     * from that list rather than written out, because a guard that disagrees with the chain it guards
     * would let the characters it missed through unescaped.
     */
    private static final String EXTENDED_ESCAPE_GUARD = characterClass(EXTENDED_ESCAPES);

    /**
     * Serializes RDF data from a DuckDB result query directly to an output file in N-Triples or
     * N-Quads format using DuckDB's {@code COPY TO} statement.
     *
     * <p>All string concatenation and escaping happens inside DuckDB's query engine, and the row count
     * comes from the {@code COPY TO} itself, so {@code resultQuery} is executed exactly once.
     *
     * @param duckdbConn the DuckDB JDBC connection
     * @param resultQuery SQL query producing the expected RDF columns
     * @param rdfFormat the RDF format — must be {@code "nt"} (N-Triples) or {@code "nq"} (N-Quads)
     * @param outputPath the output file path
     * @return the number of rows copied
     * @throws IllegalArgumentException if {@code rdfFormat} is not {@code "nt"} or {@code "nq"}
     * @throws NullPointerException if any parameter is {@code null}
     * @throws DuckDbDirectSerializationException if the DuckDB query fails
     */
    public static long serialize(Connection duckdbConn, String resultQuery, String rdfFormat, Path outputPath) {
        Objects.requireNonNull(duckdbConn, "duckdbConn must not be null");
        Objects.requireNonNull(resultQuery, "resultQuery must not be null");
        Objects.requireNonNull(rdfFormat, "rdfFormat must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");

        validateFormat(rdfFormat);

        var innerSelect = buildSerializationSelect(resultQuery, FORMAT_NQUADS.equals(rdfFormat));
        var copyToSql = buildCopyToSql(innerSelect, outputPath);

        LOG.debug("Executing DuckDB COPY TO for {} output to [{}]", rdfFormat, outputPath);

        var rowCount = executeCopyTo(duckdbConn, copyToSql);

        LOG.debug("Wrote {} rows to [{}]", rowCount, outputPath);
        return rowCount;
    }

    /**
     * Builds the SQL query that produces a visible version of the internal serialization SELECT,
     * useful for debugging and testing.
     *
     * @param resultQuery SQL query producing the expected RDF columns
     * @param rdfFormat the RDF format — must be {@code "nt"} or {@code "nq"}
     * @return the serialization SELECT SQL string
     */
    static String buildSerializationSql(String resultQuery, String rdfFormat) {
        return buildSerializationSelect(resultQuery, FORMAT_NQUADS.equals(rdfFormat));
    }

    // --- Validation ---

    private static void validateFormat(String rdfFormat) {
        if (!FORMAT_NTRIPLES.equals(rdfFormat) && !FORMAT_NQUADS.equals(rdfFormat)) {
            throw new IllegalArgumentException(("Unsupported RDF format for direct serialization: '%s'."
                            + " Only 'nt' (N-Triples) and 'nq' (N-Quads) are supported.")
                    .formatted(rdfFormat));
        }
    }

    // --- SQL construction ---

    /**
     * Builds the inner SELECT that performs NT/NQ string concatenation in SQL. Each row produces a
     * single text column containing one N-Triples or N-Quads line.
     *
     * <p>The SQL uses CASE expressions to handle different term types (IRI, BNODE, LITERAL) and
     * nested REPLACE chains for N-Triples escaping.
     */
    private static String buildSerializationSelect(String resultQuery, boolean isNQuads) {
        var subjectExpr = buildResourceExpression(SUBJECT_COL, SUBJECT_TYPE_COL);
        var predicateExpr = buildPredicateExpression();
        var objectExpr = buildObjectExpression();

        String lineExpr;
        if (isNQuads) {
            var graphExpr = buildResourceExpression(GRAPH_COL, GRAPH_TYPE_COL);
            // <subject> <predicate> <object> <graph> .
            // When graph is NULL, omit the graph part (produces N-Triple line within N-Quads file)
            lineExpr = "%s || ' ' || %s || ' ' || %s || CASE WHEN %s IS NOT NULL THEN ' ' || %s ELSE '' END || ' .'"
                    .formatted(subjectExpr, predicateExpr, objectExpr, quotedCol(GRAPH_COL), graphExpr);
        } else {
            // <subject> <predicate> <object> .
            lineExpr = "%s || ' ' || %s || ' ' || %s || ' .'".formatted(subjectExpr, predicateExpr, objectExpr);
        }

        return CTX.select(field(sql(lineExpr)).as(name("line")))
                .from(sql("(%s)".formatted(resultQuery)))
                .getSQL();
    }

    /**
     * Builds a term expression for a position that holds a resource — a subject or a graph. Both can
     * be IRIs ({@code <iri>}) or blank nodes ({@code _:id}), discriminated by their term-type column.
     */
    private static String buildResourceExpression(String column, String typeColumn) {
        return "CASE WHEN %s = '%s' THEN %s ELSE '<' || %s || '>' END"
                .formatted(quotedCol(typeColumn), TERM_TYPE_BNODE, quotedCol(column), quotedCol(column));
    }

    /**
     * Builds the predicate term expression. Predicates are always IRIs.
     */
    private static String buildPredicateExpression() {
        return "'<' || %s || '>'".formatted(quotedCol(PREDICATE_COL));
    }

    /**
     * Builds the object term expression. Objects can be IRIs, blank nodes, or literals (plain,
     * language-tagged, or datatype-annotated). Literal values are escaped per the N-Triples spec.
     *
     * <p>The escape chain appears once, with the language tag / datatype suffix split into its own
     * CASE, rather than once per literal branch — the chain is the largest expression in the query.
     */
    private static String buildObjectExpression() {
        return """
                CASE \
                WHEN %s = '%s' THEN '<' || %s || '>' \
                WHEN %s = '%s' THEN %s \
                ELSE '"' || %s || '"' || %s \
                END""".formatted(
                        quotedCol(OBJECT_TYPE_COL),
                        TERM_TYPE_IRI,
                        quotedCol(OBJECT_COL),
                        quotedCol(OBJECT_TYPE_COL),
                        TERM_TYPE_BNODE,
                        quotedCol(OBJECT_COL),
                        buildEscapeChain(quotedCol(OBJECT_COL)),
                        buildLiteralSuffixExpression());
    }

    /**
     * Builds what follows a literal's closing quote: a language tag, a datatype, or nothing.
     *
     * <p>A language tag wins over a datatype when a row carries both, and an {@code xsd:string}
     * datatype is dropped — RDF 1.1 makes {@code "x"^^xsd:string} and {@code "x"} the same term, and
     * omitting it is what the Java encoder does, so keeping the paths byte-identical costs one
     * comparison.
     */
    private static String buildLiteralSuffixExpression() {
        return """
                CASE \
                WHEN %s IS NOT NULL THEN '@' || %s \
                WHEN %s IS NOT NULL AND %s <> '%s' THEN '^^<' || %s || '>' \
                ELSE '' \
                END""".formatted(
                        quotedCol(OBJECT_LANG_COL),
                        quotedCol(OBJECT_LANG_COL),
                        quotedCol(OBJECT_DATATYPE_COL),
                        quotedCol(OBJECT_DATATYPE_COL),
                        XSD.STRING.stringValue(),
                        quotedCol(OBJECT_DATATYPE_COL));
    }

    // --- Literal escaping ---

    /**
     * Returns the control characters that need escaping but have no place in {@link #BASIC_ESCAPES}:
     * U+0000–U+001F and U+007F, less the tab / newline / carriage return every row already handles.
     */
    private static List<Escape> extendedEscapes() {
        return IntStream.rangeClosed(0x00, 0x7F)
                .filter(DuckDbDirectSerializer::needsExtendedEscape)
                .mapToObj(codePoint -> new Escape(codePoint, extendedReplacement(codePoint)))
                .toList();
    }

    private static boolean needsExtendedEscape(int codePoint) {
        if (codePoint > 0x1F && codePoint != 0x7F) {
            return false;
        }
        return codePoint != '\t' && codePoint != '\n' && codePoint != '\r';
    }

    private static String extendedReplacement(int codePoint) {
        return switch (codePoint) {
            case '\b' -> "\\b";
            case '\f' -> "\\f";
            default -> "\\u%04X".formatted(codePoint);
        };
    }

    /**
     * Builds a regex character class covering exactly the code points {@code escapes} names,
     * collapsing consecutive ones into ranges.
     */
    private static String characterClass(List<Escape> escapes) {
        var codePoints = escapes.stream().mapToInt(Escape::codePoint).sorted().toArray();

        var characterClass = new StringBuilder("[");
        var index = 0;
        while (index < codePoints.length) {
            var runEnd = index;
            while (runEnd + 1 < codePoints.length && codePoints[runEnd + 1] == codePoints[runEnd] + 1) {
                runEnd++;
            }
            characterClass.append("\\x%02X".formatted(codePoints[index]));
            if (runEnd > index) {
                characterClass.append("-\\x%02X".formatted(codePoints[runEnd]));
            }
            index = runEnd + 1;
        }
        return characterClass.append(']').toString();
    }

    /**
     * Builds the expression that escapes a literal value per the N-Triples specification.
     *
     * <p>Two chains behind a guard: a row holding one of the rarer control characters walks all 35
     * replacements, every other row walks 5. The guard is generated from the same list as the chain
     * it selects, so the two cannot disagree about which characters are rare.
     *
     * @param columnRef the SQL column reference to escape
     * @return the escaping expression
     */
    private static String buildEscapeChain(String columnRef) {
        return "CASE WHEN regexp_matches(%s, '%s') THEN %s ELSE %s END"
                .formatted(
                        columnRef,
                        EXTENDED_ESCAPE_GUARD,
                        escapeChain(columnRef, allEscapes()),
                        escapeChain(columnRef, BASIC_ESCAPES));
    }

    private static List<Escape> allEscapes() {
        return Stream.concat(BASIC_ESCAPES.stream(), EXTENDED_ESCAPES.stream()).toList();
    }

    /**
     * Nests one REPLACE per escape, innermost first. {@code CHR()} names the characters to search for
     * so that none of them has to survive SQL string quoting.
     */
    private static String escapeChain(String columnRef, List<Escape> escapes) {
        var expression = columnRef;
        for (var escape : escapes) {
            expression = "REPLACE(%s, CHR(%d), '%s')".formatted(expression, escape.codePoint(), escape.replacement());
        }
        return expression;
    }

    /**
     * Wraps the inner SELECT in a COPY TO statement for DuckDB.
     *
     * <p>Uses {@code FORMAT CSV, HEADER FALSE, DELIMITER '', QUOTE ''} to write raw text lines
     * without any CSV formatting artifacts.
     */
    private static String buildCopyToSql(String innerSelect, Path outputPath) {
        var absolutePath = outputPath.toAbsolutePath().toString();
        return "COPY (%s) TO %s (FORMAT CSV, HEADER FALSE, DELIMITER '', QUOTE '')"
                .formatted(innerSelect, inline(absolutePath));
    }

    // --- Execution ---

    /**
     * Runs the {@code COPY TO} and returns the row count it reports.
     *
     * <p>{@code executeLargeUpdate} rather than {@code executeUpdate}, whose {@code int} would cap the
     * count at 2^31 — reachable for the workloads this class exists to serve. Verified supported on the
     * pinned driver (duckdb_jdbc 1.5.1.0), exact at 0, 1 and 12,345 rows.
     */
    @SuppressWarnings("java:S2077") // SQL is constructed programmatically, not from user input
    private static long executeCopyTo(Connection duckdbConn, String copyToSql) {
        try (var statement = duckdbConn.createStatement()) {
            var reported = statement.executeLargeUpdate(copyToSql);
            // A driver may answer SUCCESS_NO_INFO (-2) rather than a count. The file is written either
            // way, so the count is clamped here rather than allowed to reach a caller that would read a
            // negative number as a failure.
            return Math.max(reported, 0L);
        } catch (SQLException e) {
            throw new DuckDbDirectSerializationException(
                    "Failed to execute DuckDB COPY TO: %s".formatted(mostSpecificLine(e)), e);
        }
    }

    /**
     * DuckDB's JDBC driver leads a failed {@code COPY} with a generic "unsuccessful or closed pending
     * query result" line and puts the diagnosis on the next one. This lifts that line to the front, so
     * a caller reading only the first line of the message sees what is actually wrong; the full text
     * stays available on the cause.
     */
    private static String mostSpecificLine(SQLException e) {
        var message = e.getMessage();
        if (message == null) {
            return e.toString();
        }
        return message.lines()
                .filter(line -> line.startsWith("Error: "))
                .findFirst()
                .orElseGet(() -> message.lines().findFirst().orElse(message));
    }

    /**
     * Returns a quoted column reference for use in SQL expressions.
     */
    private static String quotedCol(String columnName) {
        return CTX.render(field(name(columnName)));
    }
}
