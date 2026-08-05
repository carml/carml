package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.output.NTriplesTermEncoder;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The contract between the two RDF output paths: {@link DuckDbDirectSerializer}, which builds every
 * line inside DuckDB, and {@link NTriplesTermEncoder}, which builds it in Java. The direct path has
 * no production callers yet, so nothing else would notice the two drifting apart.
 *
 * <p>Equivalence is asserted at two strengths, because the paths are deliberately not identical:
 *
 * <ul>
 *   <li><strong>Byte-identical</strong> for all-ASCII literals — the escaping rules must agree
 *       exactly, down to which characters get an {@code ECHAR} ({@code \b}, {@code \t}, {@code \n},
 *       {@code \f}, {@code \r}) and which get a {@code &#92;u00XX}.
 *   <li><strong>Isomorphic as RDF</strong> once non-ASCII is involved: the Java encoder escapes every
 *       non-ASCII code point while DuckDB writes raw UTF-8. Both are legal N-Triples for the same
 *       term, and {@link #nonAscii_isRawUtf8InSqlAndEscapedInJava()} pins that difference so a change
 *       to either path has to be deliberate.
 * </ul>
 *
 * <p>Every case also asserts the invariant that motivated the escaping work in the first place: no
 * line may carry a raw control character, whatever the input contained.
 */
class DuckDbDirectSerializerEquivalenceTest {

    private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();

    private static final IRI SUBJECT = Values.iri("http://example.org/s");

    private static final IRI PREDICATE = Values.iri("http://example.org/p");

    private static final String TABLE = "eq_test";

    private static final String QUERY = "SELECT * FROM " + TABLE;

    private static final AtomicInteger OUTPUT_SEQUENCE = new AtomicInteger();

    private static Connection connection;

    @TempDir
    static Path tempDir;

    @BeforeAll
    static void setUp() throws SQLException {
        connection = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterAll
    static void tearDown() throws SQLException {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    // --- The corpus ---

    static Stream<Arguments> nastyLiterals() {
        return Stream.of(
                Arguments.of("empty", ""),
                Arguments.of("plainAscii", "Alice"),
                Arguments.of("everyPrintableAscii", codePointRange(0x20, 0x7E)),
                Arguments.of("quotesAndBackslashes", "she said \"hi\" \\ and \\\" too"),
                Arguments.of("dedicatedEchars", "a\bb\tc\nd\fe\rf"),
                Arguments.of("nul", "before" + chr(0x00) + "after"),
                Arguments.of("delete", "before" + chr(0x7F) + "after"),
                Arguments.of("everyC0Control", codePointRange(0x00, 0x1F)),
                Arguments.of("onlyControls", chr(0x00) + chr(0x0B) + chr(0x1B) + chr(0x7F)),
                Arguments.of("trailingBackslash", "ends with a backslash \\"),
                Arguments.of("looksLikeAnEscape", "\\u0041 is not an A"),
                Arguments.of("latin1", "café"),
                Arguments.of("cjk", "中文テスト"),
                Arguments.of("astralPlaneEmoji", "grinning 😀 face"),
                Arguments.of("controlsBetweenMultibyte", "中" + chr(0x01) + "文" + chr(0x1F) + "語"),
                Arguments.of("everythingAtOnce", codePointRange(0x00, 0x7F) + "café 中 😀 \\ \" done"));
    }

    private static String codePointRange(int from, int toInclusive) {
        return IntStream.rangeClosed(from, toInclusive)
                .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                .toString();
    }

    private static String chr(int codePoint) {
        return String.valueOf((char) codePoint);
    }

    // --- Tests ---

    @ParameterizedTest(name = "{0}")
    @MethodSource("nastyLiterals")
    @DisplayName("a nasty literal survives both paths as the same RDF")
    void nastyLiteral_producesTheSameRdfThroughBothPaths(String name, String label) throws Exception {
        var statements = List.of(statement(Values.literal(label)));

        if (label.chars().allMatch(character -> character < 0x80)) {
            assertBytesIdentical(statements, "nt");
        } else {
            assertEquivalentRdf(statements, "nt");
        }
    }

    @Test
    @DisplayName("every ASCII code point is escaped exactly as the Java encoder escapes it")
    void everyAsciiCodePoint_isEscapedExactlyAsTheJavaEncoderDoes() throws Exception {
        // One row per code point in a single query, so the run mixes rows that take the cheap five-way
        // chain with rows that take the full one — which is where a guard that disagrees with the chain
        // it selects would surface, as an unescaped control character in one row and not the next.
        var statements = IntStream.rangeClosed(0x00, 0x7F)
                .mapToObj(codePoint -> statement(
                        Values.iri("http://example.org/p/%02X".formatted(codePoint)),
                        Values.literal("x" + chr(codePoint) + "y")))
                .toList();

        assertBytesIdentical(statements, "nt");
    }

    @Test
    @DisplayName("the paths differ on non-ASCII, and only in the way documented")
    void nonAscii_isRawUtf8InSqlAndEscapedInJava() throws Exception {
        var statements = List.of(statement(Values.literal("café")));

        var fromSql = serializeWithDuckDb(statements, "nt");
        var fromJava = serializeWithJavaEncoder(statements);

        assertThat(fromSql).contains("\"café\"").doesNotContain("\\u00E9");
        assertThat(fromJava).contains("\"caf\\u00E9\"").doesNotContain("café");
        assertIsomorphic(fromSql, fromJava, RDFFormat.NTRIPLES);
    }

    static Stream<Arguments> objectTermTypes() {
        return Stream.of(
                Arguments.of("iri", Values.iri("http://example.org/o")),
                Arguments.of("bnode", Values.bnode("b1")),
                Arguments.of("plainLiteral", Values.literal("plain")),
                Arguments.of("langTaggedLiteral", Values.literal("hello", "en")),
                Arguments.of("typedLiteral", Values.literal(42)),
                Arguments.of("explicitXsdStringLiteral", Values.literal("plain", XSD.STRING)),
                Arguments.of("literalNeedingEscapes", Values.literal("tab\there")),
                Arguments.of("langTaggedLiteralNeedingEscapes", Values.literal("tab\there", "en")),
                Arguments.of("typedLiteralNeedingEscapes", Values.literal("tab\there", XSD.TOKEN)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("objectTermTypes")
    @DisplayName("each object term type is written identically by both paths")
    void objectTermType_isWrittenIdenticallyByBothPaths(String name, Value object) throws Exception {
        assertBytesIdentical(List.of(statement(object)), "nt");
    }

    @Test
    @DisplayName("an xsd:string datatype is dropped, as RDF 1.1 allows and the Java encoder does")
    void xsdStringDatatype_isOmitted() throws Exception {
        var output = serializeWithDuckDb(List.of(statement(Values.literal("plain", XSD.STRING))), "nt");

        assertThat(output).isEqualTo("<http://example.org/s> <http://example.org/p> \"plain\" .\n");
    }

    @Test
    @DisplayName("blank node subjects and objects survive both paths")
    void blankNodes_areWrittenIdenticallyByBothPaths() throws Exception {
        var bnode = Values.bnode("b1");
        var statements = List.of(
                VF.createStatement(bnode, PREDICATE, Values.literal("from a blank node")),
                VF.createStatement(SUBJECT, PREDICATE, bnode));

        assertBytesIdentical(statements, "nt");
    }

    @Test
    @DisplayName("N-Quads: graphs are written identically by both paths")
    void namedGraphs_areWrittenIdenticallyByBothPaths() throws Exception {
        var graph = Values.iri("http://example.org/g");
        var statements = List.of(
                VF.createStatement(SUBJECT, PREDICATE, Values.literal("in a graph"), graph),
                VF.createStatement(SUBJECT, PREDICATE, Values.literal("in the default graph")));

        assertBytesIdentical(statements, "nq");
    }

    // --- Subject term-type discrimination ---

    @Test
    @DisplayName("without subject_type, a subject starting with _: is read as a blank node")
    void withoutSubjectTypeColumn_theUnderscoreColonPrefixDecides() throws Exception {
        createTable(false);
        insertRawRow(false, "_:looksLikeABlankNode", null, null, null);

        assertThat(serializeToString("nt")).startsWith("_:looksLikeABlankNode <");
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"x:foo", "c:data/1", "s:1", "urn:isbn:1", "http://example.org/s"})
    @DisplayName("the prefix heuristic treats no IRI as a blank node, whatever its scheme")
    void withoutSubjectTypeColumn_shortSchemeIrisAreStillIris(String subject) throws Exception {
        // Written with LIKE '_:%' this failed for every one-letter scheme, because _ is LIKE's
        // single-character wildcard — so x:foo came out as a bare `x:foo`, which no parser accepts.
        // RFC 3986 allows a one-letter scheme, so these are well-formed IRIs, not malformed input.
        createTable(false);
        insertRawRow(false, subject, null, null, null);

        assertThat(serializeToString("nt")).startsWith("<%s> <".formatted(subject));
    }

    @Test
    @DisplayName("with subject_type='IRI', a subject starting with _: stays an IRI")
    void withSubjectTypeColumn_anUnderscoreColonSubjectStaysAnIri() throws Exception {
        // The reason the column exists. The prefix heuristic cannot tell a blank node from an IRI that
        // happens to start with _:, and silently picking the wrong term type changes what the output
        // means rather than making it fail to parse.
        createTable(true);
        insertRawRow(true, "_:looksLikeABlankNode", "IRI", null, null);

        assertThat(serializeToString("nt")).startsWith("<_:looksLikeABlankNode> <");
    }

    @Test
    @DisplayName("with subject_type='BNODE', the subject is a blank node")
    void withSubjectTypeColumn_bnodeIsHonoured() throws Exception {
        createTable(true);
        insertRawRow(true, "_:b1", "BNODE", null, null);

        assertThat(serializeToString("nt")).startsWith("_:b1 <");
    }

    @Test
    @DisplayName("a NULL subject_type is treated as an IRI")
    void withSubjectTypeColumn_nullMeansIri() throws Exception {
        createTable(true);
        insertRawRow(true, "http://example.org/s", null, null, null);

        assertThat(serializeToString("nt")).startsWith("<http://example.org/s> <");
    }

    // --- Graph term-type discrimination ---

    @Test
    @DisplayName("a blank node graph is written as a blank node, not wrapped in angle brackets")
    void blankNodeGraph_isWrittenIdenticallyByBothPaths() throws Exception {
        // Wrapping it produced <_:g1>: syntactically valid, silently a different term from the one
        // the Java encoder writes, and therefore output that parses but says something else.
        var statements = List.of(VF.createStatement(SUBJECT, PREDICATE, Values.literal("v"), Values.bnode("g1")));

        assertBytesIdentical(statements, "nq");
    }

    @Test
    @DisplayName("without graph_type, a graph starting with _: is read as a blank node")
    void withoutGraphTypeColumn_theUnderscoreColonPrefixDecides() throws Exception {
        createTable(false);
        insertRawRow(false, "http://example.org/s", null, "_:g1", null);

        assertThat(serializeToString("nq")).endsWith("\"value\" _:g1 .\n");
    }

    @Test
    @DisplayName("with graph_type='IRI', a graph starting with _: stays an IRI")
    void withGraphTypeColumn_anUnderscoreColonGraphStaysAnIri() throws Exception {
        createTable(true);
        insertRawRow(true, "http://example.org/s", "IRI", "_:looksLikeABlankNode", "IRI");

        assertThat(serializeToString("nq")).endsWith("\"value\" <_:looksLikeABlankNode> .\n");
    }

    @Test
    @DisplayName("a NULL graph is omitted entirely, whether or not graph_type is present")
    void nullGraph_isOmitted() throws Exception {
        createTable(true);
        insertRawRow(true, "http://example.org/s", "IRI", null, null);

        assertThat(serializeToString("nq")).endsWith("\"value\" .\n");
    }

    // --- Assertions ---

    /**
     * Asserts the two paths produce the same bytes, modulo line order — DuckDB makes no ordering
     * promise for a {@code COPY TO}, and N-Triples attaches no meaning to it either.
     */
    private static void assertBytesIdentical(List<Statement> statements, String rdfFormat) throws Exception {
        var fromSql = serializeWithDuckDb(statements, rdfFormat);
        var fromJava = serializeWithJavaEncoder(statements);

        assertWellFormedLines(fromSql, statements.size());
        assertThat(sortedLines(fromSql)).containsExactlyElementsOf(sortedLines(fromJava));
        assertIsomorphic(fromSql, fromJava, formatOf(rdfFormat));
    }

    /** Asserts only that both paths denote the same RDF, which is all that holds for non-ASCII. */
    private static void assertEquivalentRdf(List<Statement> statements, String rdfFormat) throws Exception {
        var fromSql = serializeWithDuckDb(statements, rdfFormat);

        assertWellFormedLines(fromSql, statements.size());
        assertIsomorphic(fromSql, serializeWithJavaEncoder(statements), formatOf(rdfFormat));
    }

    /**
     * The invariant behind the escaping: the N-Triples grammar forbids raw U+0000–U+001F and U+007F
     * in a literal.
     *
     * <p>Counting statement terminators rather than inspecting each line is what catches the worst of
     * those characters. A raw newline splits one statement into two, and both halves then look free of
     * control characters — so a per-line scan reports nothing wrong precisely when the damage is
     * greatest.
     */
    private static void assertWellFormedLines(String output, int expectedStatements) {
        assertThat(output.chars().filter(character -> character == '\n').count())
                .withFailMessage("Expected %d statement(s), got: %s", expectedStatements, visible(output))
                .isEqualTo(expectedStatements);

        assertThat(output.chars()
                        .filter(character -> (character < 0x20 && character != '\n') || character == 0x7F)
                        .count())
                .withFailMessage("Output carries a raw control character: %s", visible(output))
                .isZero();
    }

    private static void assertIsomorphic(String fromSql, String fromJava, RDFFormat rdfFormat) throws IOException {
        assertThat(Models.isomorphic(parse(fromSql, rdfFormat), parse(fromJava, rdfFormat)))
                .withFailMessage(
                        "The two serializers disagree.%nDuckDB: %s%nJava  : %s", visible(fromSql), visible(fromJava))
                .isTrue();
    }

    // --- Helpers ---

    private static Statement statement(Value object) {
        return VF.createStatement(SUBJECT, PREDICATE, object);
    }

    private static Statement statement(IRI predicate, Value object) {
        return VF.createStatement(SUBJECT, predicate, object);
    }

    private static RDFFormat formatOf(String rdfFormat) {
        return "nq".equals(rdfFormat) ? RDFFormat.NQUADS : RDFFormat.NTRIPLES;
    }

    private static List<String> sortedLines(String output) {
        return output.lines().sorted().toList();
    }

    /** Renders control characters so a failure message stays readable. */
    private static String visible(String output) {
        var rendered = new StringBuilder();
        output.codePoints()
                .forEach(codePoint -> rendered.append(
                        codePoint < 0x20 || codePoint == 0x7F
                                ? "<%02X>".formatted(codePoint)
                                : new String(Character.toChars(codePoint))));
        return rendered.toString();
    }

    private static Model parse(String output, RDFFormat rdfFormat) throws IOException {
        try (var in = new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8))) {
            return Rio.parse(in, rdfFormat);
        }
    }

    private static String serializeWithJavaEncoder(List<Statement> statements) {
        var encoder = NTriplesTermEncoder.builder().build();
        var bytes = new ByteArrayOutputStream();
        statements.forEach(statement -> bytes.writeBytes(encoder.encodeNQuad(
                statement.getSubject(), statement.getPredicate(), statement.getObject(), statement.getContext())));
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static String serializeWithDuckDb(List<Statement> statements, String rdfFormat) throws Exception {
        createTable(true);
        try (var insert =
                connection.prepareStatement("INSERT INTO %s VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)".formatted(TABLE))) {
            for (var statement : statements) {
                bind(insert, statement);
                insert.execute();
            }
        }
        return serializeToString(rdfFormat);
    }

    private static void bind(PreparedStatement insert, Statement statement) throws SQLException {
        var object = statement.getObject();
        var graph = statement.getContext();

        insert.setString(1, termString(statement.getSubject()));
        insert.setString(2, termType(statement.getSubject()));
        insert.setString(3, statement.getPredicate().stringValue());
        insert.setString(4, termString(object));
        insert.setString(5, termType(object));
        insert.setString(6, language(object));
        insert.setString(7, datatype(object));
        insert.setString(8, graph == null ? null : termString(graph));
        insert.setString(9, graph == null ? null : termType(graph));
    }

    /** Blank nodes travel through the column contract with their {@code _:} prefix attached. */
    private static String termString(Value value) {
        return value instanceof BNode bnode ? "_:" + bnode.getID() : value.stringValue();
    }

    private static String termType(Value term) {
        if (term instanceof IRI) {
            return "IRI";
        }
        return term instanceof BNode ? "BNODE" : "LITERAL";
    }

    private static String language(Value object) {
        return object instanceof Literal literal ? literal.getLanguage().orElse(null) : null;
    }

    /**
     * Mirrors what a producer of the column contract would emit: no datatype for a language-tagged
     * literal, and the literal's own datatype otherwise — including {@code xsd:string} for plain
     * literals, which the serializer is expected to drop again.
     */
    private static String datatype(Value object) {
        if (!(object instanceof Literal literal) || literal.getLanguage().isPresent()) {
            return null;
        }
        return literal.getDatatype().stringValue();
    }

    /**
     * Creates the column contract, with or without the optional term-type columns. Without them the
     * serializer falls back to the {@code _:} prefix heuristic for subjects and graphs.
     */
    private static void createTable(boolean withTypeColumns) throws SQLException {
        var subjectTypeColumn = withTypeColumns ? "subject_type VARCHAR, " : "";
        var graphTypeColumn = withTypeColumns ? ", graph_type VARCHAR" : "";

        try (var statement = connection.createStatement()) {
            statement.execute("CREATE OR REPLACE TABLE %s (subject VARCHAR, %spredicate VARCHAR, object VARCHAR,"
                            .formatted(TABLE, subjectTypeColumn)
                    + " object_type VARCHAR, object_lang VARCHAR, object_datatype VARCHAR, graph VARCHAR%s)"
                            .formatted(graphTypeColumn));
        }
    }

    /** Inserts a row whose subject and graph are given raw, bypassing the RDF4J-derived binding. */
    private static void insertRawRow(
            boolean withTypeColumns, String subject, String subjectType, String graph, String graphType)
            throws SQLException {
        var subjectTypeValue = withTypeColumns ? "?, " : "";
        var graphTypeValue = withTypeColumns ? ", ?" : "";

        try (var insert = connection.prepareStatement(
                "INSERT INTO %s VALUES (?, %s'http://example.org/p', 'value', 'LITERAL', NULL, NULL, ?%s)"
                        .formatted(TABLE, subjectTypeValue, graphTypeValue))) {
            var index = 1;
            insert.setString(index++, subject);
            if (withTypeColumns) {
                insert.setString(index++, subjectType);
            }
            insert.setString(index++, graph);
            if (withTypeColumns) {
                insert.setString(index, graphType);
            }
            insert.execute();
        }
    }

    private static String serializeToString(String rdfFormat) throws IOException {
        var outputPath = tempDir.resolve("equivalence-%d.%s".formatted(OUTPUT_SEQUENCE.incrementAndGet(), rdfFormat));
        DuckDbDirectSerializer.serialize(connection, QUERY, rdfFormat, outputPath);
        return Files.readString(outputPath, StandardCharsets.UTF_8);
    }
}
