package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.logicalview.directserialization.DedupPlan;
import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.Guard;
import io.carml.logicalview.directserialization.GuardKind;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.logicalview.directserialization.PomBranch;
import io.carml.logicalview.directserialization.TemplatePart;
import io.carml.logicalview.directserialization.TermRecipe;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Unit tests over the SQL a {@link DirectPlan} renders to, including golden snapshots so any change
 * to the generated text shows up as a diff rather than only as a behavioural difference.
 *
 * <p>The plans are built by hand rather than taken from the planner, so a fixture's branch order — and
 * with it the golden text — is the fixture's own, not a mapping's. A real mapping's order is stable too:
 * the model's {@code Set} properties are an unmodifiable view over a {@code java.util.LinkedHashSet}
 * (measured, not assumed — Lombok's {@code @Singular} builds one), so iteration follows insertion rather
 * than being salted the way {@code Set.copyOf} is. Nothing here needs that, though: branch order decides
 * only line order in the output, which N-Triples attaches no meaning to.
 */
class DuckDbDirectPlanCompilerTest {

    private static final String VIEW_SQL = "SELECT * FROM v";

    private static final String SECOND_VIEW_SQL = "SELECT * FROM w";

    private static final String GOLDEN_DIR = "/direct-serialization/golden/";

    // --- Fixtures ---

    /** The KROWN flat-CSV shape: a template subject, a class triple, and two reference literals. */
    private static DirectPlan krownFlatPlan() {
        var subject = new TermRecipe.TemplateIri(
                List.of(new TemplatePart.Literal("http://example.org/person/"), new TemplatePart.FieldRef("id")));
        return new DirectPlan(
                subject,
                List.of(
                        new PomBranch(
                                new TermRecipe.ConstantIri("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"),
                                new TermRecipe.ConstantIri("http://example.org/Person"),
                                Optional.empty(),
                                Set.of("id"),
                                Set.of()),
                        new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/name"),
                                new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                                Optional.empty(),
                                orderedSet("id", "name"),
                                Set.of()),
                        new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/age"),
                                new TermRecipe.ReferenceLiteral(
                                        "age",
                                        Optional.empty(),
                                        Optional.of("http://www.w3.org/2001/XMLSchema#integer")),
                                Optional.empty(),
                                orderedSet("id", "age"),
                                Set.of())),
                DedupPlan.NONE,
                List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "id"), new Guard(GuardKind.CANONICAL_XSD_INTEGER, "age")),
                OutputFormat.NTRIPLES);
    }

    /** Nothing but constants, so no row can be excluded and no WHERE clause is needed. */
    private static DirectPlan constantsOnlyPlan() {
        return new DirectPlan(
                new TermRecipe.ConstantIri("http://example.org/s"),
                List.of(new PomBranch(
                        new TermRecipe.ConstantIri("http://example.org/p"),
                        new TermRecipe.ConstantLiteral(
                                "it's \"quoted\"", Optional.empty(), Optional.of("http://example.org/myType")),
                        Optional.empty(),
                        Set.of(),
                        Set.of())),
                DedupPlan.NONE,
                List.of(),
                OutputFormat.NTRIPLES);
    }

    /** A named graph, a language tag, and a template in literal position. */
    private static DirectPlan graphAndLanguagePlan() {
        return new DirectPlan(
                new TermRecipe.TemplateIri(
                        List.of(new TemplatePart.Literal("http://example.org/"), new TemplatePart.FieldRef("id"))),
                List.of(new PomBranch(
                        new TermRecipe.ConstantIri("http://example.org/label"),
                        new TermRecipe.TemplateLiteral(
                                List.of(
                                        new TemplatePart.Literal("Mr "),
                                        new TemplatePart.FieldRef("last"),
                                        new TemplatePart.Literal("!")),
                                Optional.of("en-GB"),
                                Optional.empty()),
                        Optional.of(new TermRecipe.TemplateIri(List.of(
                                new TemplatePart.Literal("http://example.org/graph/"),
                                new TemplatePart.FieldRef("tenant")))),
                        orderedSet("id", "last", "tenant"),
                        Set.of())),
                DedupPlan.NONE,
                List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "id"), new Guard(GuardKind.IRI_SAFE_ASCII, "tenant")),
                OutputFormat.NTRIPLES);
    }

    /**
     * The two constant-literal shapes the compiler has to keep apart: an explicit {@code xsd:string}
     * datatype, which it passes through for the serializer to suppress, and a language tag, which lands
     * in a different column.
     */
    private static DirectPlan constantLiteralsPlan() {
        return new DirectPlan(
                new TermRecipe.ConstantIri("http://example.org/s"),
                List.of(
                        new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/typed"),
                                new TermRecipe.ConstantLiteral(
                                        "plain", Optional.empty(), Optional.of(XSD.STRING.stringValue())),
                                Optional.empty(),
                                Set.of(),
                                Set.of()),
                        new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/tagged"),
                                new TermRecipe.ConstantLiteral("hello", Optional.of("en"), Optional.empty()),
                                Optional.empty(),
                                Set.of(),
                                Set.of())),
                DedupPlan.NONE,
                List.of(),
                OutputFormat.NTRIPLES);
    }

    /** Four branches out of one predicate-object map: two predicates over two objects. */
    private static DirectPlan multiPredicateObjectPlan() {
        var subject = new TermRecipe.TemplateIri(
                List.of(new TemplatePart.Literal("http://example.org/"), new TemplatePart.FieldRef("id")));
        var predicates = List.of(
                new TermRecipe.ConstantIri("http://example.org/p1"),
                new TermRecipe.ConstantIri("http://example.org/p2"));
        var objects = List.<TermRecipe>of(
                new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                new TermRecipe.ReferenceLiteral("nick", Optional.empty(), Optional.empty()));

        var branches = predicates.stream()
                .flatMap(predicate -> objects.stream()
                        .map(object -> new PomBranch(
                                predicate,
                                object,
                                Optional.empty(),
                                orderedSet("id", object.referencedFields().get(0)),
                                Set.of())))
                .toList();

        return new DirectPlan(
                subject,
                branches,
                DedupPlan.NONE,
                List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                OutputFormat.NTRIPLES);
    }

    /**
     * A nullable graph map, as the planner shapes it: the graph-present branch and its companion, which
     * emits into the default graph for exactly the rows whose graph term is absent.
     */
    private static DirectPlan nullableGraphPlan() {
        var subject = new TermRecipe.TemplateIri(
                List.of(new TemplatePart.Literal("http://example.org/"), new TemplatePart.FieldRef("id")));
        var predicate = new TermRecipe.ConstantIri("http://example.org/name");
        var object = new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty());
        var graph = new TermRecipe.TemplateIri(List.of(
                new TemplatePart.Literal("http://example.org/g/"),
                new TemplatePart.FieldRef("region"),
                new TemplatePart.Literal("/"),
                new TemplatePart.FieldRef("tenant")));

        return new DirectPlan(
                subject,
                List.of(
                        new PomBranch(
                                predicate,
                                object,
                                Optional.of(graph),
                                orderedSet("id", "name", "region", "tenant"),
                                Set.of()),
                        new PomBranch(
                                predicate,
                                object,
                                Optional.empty(),
                                orderedSet("id", "name"),
                                orderedSet("region", "tenant"))),
                DedupPlan.NONE,
                List.of(),
                OutputFormat.NQUADS);
    }

    private static Set<String> orderedSet(String... values) {
        return new LinkedHashSet<>(List.of(values));
    }

    @Nested
    class GoldenSql {

        static Stream<Arguments> fixtures() {
            return Stream.of(
                    Arguments.of("krown-flat", krownFlatPlan()),
                    Arguments.of("constants-only", constantsOnlyPlan()),
                    Arguments.of("graph-and-language", graphAndLanguagePlan()),
                    Arguments.of("constant-literals", constantLiteralsPlan()),
                    Arguments.of("multi-predicate-object", multiPredicateObjectPlan()),
                    Arguments.of("nullable-graph", nullableGraphPlan()));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("fixtures")
        @DisplayName("the term SQL matches its golden snapshot")
        void termSql_matchesGoldenSnapshot(String name, DirectPlan plan) throws IOException {
            assertThat(DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL)).isEqualTo(golden(name + "-term.sql"));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("fixtures")
        @DisplayName("the guard SQL matches its golden snapshot, or there are no guards to check")
        void guardCheckSql_matchesGoldenSnapshot(String name, DirectPlan plan) throws IOException {
            if (plan.guards().isEmpty()) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> DuckDbDirectPlanCompiler.guardCheckSql(plan, VIEW_SQL, 0));
                return;
            }
            assertThat(DuckDbDirectPlanCompiler.guardCheckSql(plan, VIEW_SQL, 0))
                    .isEqualTo(golden(name + "-guard.sql"));
        }

        private static String golden(String resourceName) throws IOException {
            try (InputStream in = DuckDbDirectPlanCompilerTest.class.getResourceAsStream(GOLDEN_DIR + resourceName)) {
                assertThat(in)
                        .as("golden resource %s%s is missing", GOLDEN_DIR, resourceName)
                        .isNotNull();
                return new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
            }
        }
    }

    @Nested
    class ColumnContract {

        @Test
        @DisplayName("every branch projects all nine contract columns, in contract order")
        void termSql_projectsTheWholeColumnContract() {
            var sql = DuckDbDirectPlanCompiler.termSql(krownFlatPlan(), VIEW_SQL);

            sql.lines()
                    .filter(line -> line.startsWith("select"))
                    .forEach(branch -> assertThat(branch)
                            .containsSubsequence(
                                    "\"subject\"",
                                    "\"subject_type\"",
                                    "\"predicate\"",
                                    "\"object\"",
                                    "\"object_type\"",
                                    "\"object_lang\"",
                                    "\"object_datatype\"",
                                    "\"graph\"",
                                    "\"graph_type\""));
        }

        @Test
        @DisplayName("the term-type columns are constants, because no recipe can produce a blank node")
        void termSql_emitsConstantResourceTermTypes() {
            var sql = DuckDbDirectPlanCompiler.termSql(krownFlatPlan(), VIEW_SQL);

            assertThat(sql).contains("'IRI' \"subject_type\"").contains("'IRI' \"graph_type\"");
            assertThat(sql).doesNotContain("BNODE");
        }

        @Test
        @DisplayName("branches are combined with UNION ALL, one per statement shape")
        void termSql_unionsOneSelectPerBranch() {
            var sql = DuckDbDirectPlanCompiler.termSql(krownFlatPlan(), VIEW_SQL);

            assertThat(sql.lines().filter("UNION ALL"::equals).count()).isEqualTo(2);
            assertThat(sql.lines().filter(line -> line.startsWith("select")).count())
                    .isEqualTo(3);
        }
    }

    @Nested
    class NullReferenceExclusion {

        @Test
        @DisplayName("a branch filters on every field its terms read, in a stable order")
        void termSql_filtersOnAllRequiredFields() {
            var plan = krownFlatPlan();

            var sql = DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL);

            assertThat(sql).contains("where (\"id\" IS NOT NULL AND \"name\" IS NOT NULL)");
            assertThat(sql).contains("where (\"age\" IS NOT NULL AND \"id\" IS NOT NULL)");
        }

        @Test
        @DisplayName("the filter order does not depend on the set's iteration order")
        void termSql_ordersTheFilterIndependentlyOfTheSet() {
            // Set.copyOf hands back an implementation whose iteration order is salted per JVM run, so
            // a filter built in encounter order would make the SQL — and any golden snapshot of it —
            // differ between runs of the same plan.
            var forwards = branchRequiring(orderedSet("zeta", "alpha", "mu"));
            var backwards = branchRequiring(orderedSet("mu", "alpha", "zeta"));

            assertThat(DuckDbDirectPlanCompiler.termSql(forwards, VIEW_SQL))
                    .isEqualTo(DuckDbDirectPlanCompiler.termSql(backwards, VIEW_SQL))
                    .contains("where (\"alpha\" IS NOT NULL AND \"mu\" IS NOT NULL AND \"zeta\" IS NOT NULL)");
        }

        @Test
        @DisplayName("a branch reading no field carries no filter")
        void termSql_omitsTheFilterWhenNothingCanBeNull() {
            assertThat(DuckDbDirectPlanCompiler.termSql(constantsOnlyPlan(), VIEW_SQL))
                    .doesNotContain("where");
        }

        private static DirectPlan branchRequiring(Set<String> requiredNonNullFields) {
            return new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ReferenceLiteral("alpha", Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            requiredNonNullFields,
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);
        }
    }

    @Nested
    class Refusals {

        @Test
        @DisplayName("a plan asking for DISTINCT is refused rather than silently run without it")
        void termSql_refusesADedupingPlan() {
            // Unreachable from the planner today: DedupPlan.DISTINCT is never produced, because
            // distinct-over-lines is not what any DedupStrategy does. A future plan that says otherwise
            // must not quietly lose its deduplication here.
            var plan = new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ConstantIri("http://example.org/o"),
                            Optional.empty(),
                            Set.of(),
                            Set.of())),
                    DedupPlan.DISTINCT,
                    List.of(),
                    OutputFormat.NTRIPLES);

            var exception = assertThrows(
                    IllegalArgumentException.class, () -> DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL));

            assertThat(exception.getMessage()).contains("DISTINCT");
        }

        static Stream<Arguments> literalRecipesInResourcePositions() {
            return Stream.of(
                    Arguments.of(
                            "subject",
                            new TermRecipe.ReferenceLiteral("v", Optional.empty(), Optional.empty()),
                            null,
                            null),
                    Arguments.of(
                            "predicate",
                            null,
                            new TermRecipe.ConstantLiteral("p", Optional.empty(), Optional.empty()),
                            null),
                    Arguments.of(
                            "graph",
                            null,
                            null,
                            new TermRecipe.TemplateLiteral(
                                    List.of(new TemplatePart.Literal("g")), Optional.empty(), Optional.empty())));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("literalRecipesInResourcePositions")
        @DisplayName("a literal recipe in a resource position is refused, naming the position")
        void termSql_refusesALiteralInAResourcePosition(
                String position, TermRecipe subject, TermRecipe predicate, TermRecipe graph) {
            var plan = new DirectPlan(
                    subject == null ? new TermRecipe.ConstantIri("http://example.org/s") : subject,
                    List.of(new PomBranch(
                            predicate == null ? new TermRecipe.ConstantIri("http://example.org/p") : predicate,
                            new TermRecipe.ConstantIri("http://example.org/o"),
                            Optional.ofNullable(graph),
                            Set.of(),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);

            var exception = assertThrows(
                    IllegalArgumentException.class, () -> DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL));

            // The position has to be named as the position, not merely appear somewhere in the message: a
            // recipe's own toString carries field and text names that could match by accident.
            assertThat(exception.getMessage()).startsWith("The %s position holds an IRI".formatted(position));
        }
    }

    @Nested
    class ConstantSplicing {

        @Test
        @DisplayName("a quote in a constant is escaped for SQL, not for N-Triples")
        void termSql_doublesQuotesInSqlLiterals() {
            // N-Triples escaping stays in the serializer; what happens here is only what SQL needs to
            // carry the string through.
            var sql = DuckDbDirectPlanCompiler.termSql(constantsOnlyPlan(), VIEW_SQL);

            assertThat(sql).contains("'it''s \"quoted\"'");
        }

        @Test
        @DisplayName("a NUL in a constant is spliced through chr(0), which a quoted literal cannot carry")
        void termSql_splicesNulThroughChr() {
            // DuckDB's parser ends a quoted string at the first NUL byte — verified: the whole statement
            // fails with "unterminated quoted string". Spliced this way the term still reaches the
            // serializer's escape chain, which turns it into \u0000.
            var plan = new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ConstantLiteral("a\u0000b", Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            Set.of(),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);

            assertThat(DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL)).contains("'a' || chr(0) || 'b'");
        }

        static Stream<Arguments> nulPositions() {
            return Stream.of(
                    Arguments.of("leading", "\u0000tail", "'' || chr(0) || 'tail'"),
                    Arguments.of("trailing", "head\u0000", "'head' || chr(0) || ''"),
                    Arguments.of("only", "\u0000", "'' || chr(0) || ''"),
                    Arguments.of("doubled", "\u0000\u0000", "'' || chr(0) || '' || chr(0) || ''"),
                    Arguments.of("middle", "a\u0000b", "'a' || chr(0) || 'b'"));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("nulPositions")
        @DisplayName("a NUL is spliced wherever in the value it sits")
        void termSql_splicesNulAtEveryPosition(String position, String value, String expected) {
            // A leading NUL is the case an index check can get wrong: indexOf returns 0, which is still
            // "found", so the fast path must not be taken for it.
            var plan = new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ConstantLiteral(value, Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            Set.of(),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);

            assertThat(DuckDbDirectPlanCompiler.termSql(plan, VIEW_SQL)).contains(expected);
        }
    }

    @Nested
    class ConstantLiterals {

        @Test
        @DisplayName("a constant literal's language and datatype land in their own columns, not each other's")
        void termSql_keepsConstantLanguageAndDatatypeApart() {
            var sql = DuckDbDirectPlanCompiler.termSql(constantLiteralsPlan(), VIEW_SQL);

            assertThat(sql)
                    .contains("'%s' \"object_datatype\"".formatted(XSD.STRING.stringValue()))
                    .contains("'en' \"object_lang\"");
            assertThat(sql).doesNotContain("'en' \"object_datatype\"");
            assertThat(sql).doesNotContain("'%s' \"object_lang\"".formatted(XSD.STRING.stringValue()));
        }

        @Test
        @DisplayName("an explicit xsd:string datatype is passed through, not suppressed here")
        void termSql_passesXsdStringThroughToTheSerializer() {
            // Suppressing it is the serializer's job, so that both output paths make the same decision in
            // the same place. The compiler emitting it is what the serializer's suppression acts on.
            var sql = DuckDbDirectPlanCompiler.termSql(constantLiteralsPlan(), VIEW_SQL);

            assertThat(sql).contains("'%s' \"object_datatype\"".formatted(XSD.STRING.stringValue()));
        }
    }

    @Nested
    class GuardRendering {

        @Test
        @DisplayName("each guard becomes its own count, in plan order")
        void guardCheckSql_countsEachGuardSeparately() {
            var sql = DuckDbDirectPlanCompiler.guardCheckSql(krownFlatPlan(), VIEW_SQL, 0);

            assertThat(sql).contains("\"guard_0\"").contains("\"guard_1\"").doesNotContain("\"guard_2\"");
            assertThat(sql).containsSubsequence("\"id\"", "\"age\"");
        }

        @Test
        @DisplayName("a guard's NULL case is spelled out rather than left to three-valued logic")
        void guardCheckSql_statesTheNullCaseExplicitly() {
            var sql = DuckDbDirectPlanCompiler.guardCheckSql(krownFlatPlan(), VIEW_SQL, 0);

            assertThat(sql).contains("\"id\" IS NOT NULL AND NOT regexp_matches(");
        }

        @Test
        @DisplayName("the rendered pattern is the guard kind's own regex, unaltered")
        void guardCheckSql_rendersTheGuardKindsRegex() {
            var sql = DuckDbDirectPlanCompiler.guardCheckSql(krownFlatPlan(), VIEW_SQL, 0);

            assertThat(sql)
                    .contains(GuardKind.IRI_SAFE_ASCII.getRegex())
                    .contains(GuardKind.CANONICAL_XSD_INTEGER.getRegex());
        }
    }

    @Nested
    class MultiPlanRendering {

        /** A second mapping over a second source, so the two plans cannot share a CTE. */
        private static DirectPlan secondPlan() {
            return new DirectPlan(
                    new TermRecipe.TemplateIri(List.of(
                            new TemplatePart.Literal("http://example.org/order/"), new TemplatePart.FieldRef("oid"))),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/total"),
                            new TermRecipe.ReferenceLiteral("total", Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            orderedSet("oid", "total"),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "oid")),
                    OutputFormat.NTRIPLES);
        }

        @Test
        @DisplayName("two mappings render into one query matching its golden snapshot")
        void termSql_matchesGoldenSnapshot_forTwoPlans() throws IOException {
            var sql = DuckDbDirectPlanCompiler.termSql(
                    List.of(krownFlatPlan(), secondPlan()), List.of(VIEW_SQL, SECOND_VIEW_SQL));

            assertThat(sql).isEqualTo(golden("combined-two-mappings-term.sql"));
        }

        @Test
        @DisplayName("each plan reads only its own view, so one WITH clause can hold both")
        void termSql_bindsOneCtePerView() {
            var sql = DuckDbDirectPlanCompiler.termSql(
                    List.of(krownFlatPlan(), secondPlan()), List.of(VIEW_SQL, SECOND_VIEW_SQL));

            assertThat(sql).containsOnlyOnce("carml_view_0 AS (%s)".formatted(VIEW_SQL));
            assertThat(sql).containsOnlyOnce("carml_view_1 AS (%s)".formatted(SECOND_VIEW_SQL));

            var firstPlanBranches = sql.lines()
                    .filter(line -> line.contains("http://example.org/person/"))
                    .toList();
            assertThat(firstPlanBranches)
                    .isNotEmpty()
                    .allSatisfy(line ->
                            assertThat(line).contains("from carml_view_0").doesNotContain("from carml_view_1"));

            var secondPlanBranches = sql.lines()
                    .filter(line -> line.contains("http://example.org/order/"))
                    .toList();
            assertThat(secondPlanBranches)
                    .isNotEmpty()
                    .allSatisfy(line ->
                            assertThat(line).contains("from carml_view_1").doesNotContain("from carml_view_0"));
        }

        @Test
        @DisplayName("a guard check names the CTE of the plan it belongs to")
        void guardCheckSql_namesThePlansOwnCte() {
            var sql = DuckDbDirectPlanCompiler.guardCheckSql(secondPlan(), SECOND_VIEW_SQL, 1);

            assertThat(sql).startsWith("WITH carml_view_1 AS").contains("from carml_view_1");
        }

        @Test
        @DisplayName("a plan without a view query, or a view query without a plan, is refused")
        void termSql_refusesMismatchedInput() {
            var plans = List.of(krownFlatPlan(), secondPlan());
            var oneView = List.of(VIEW_SQL);

            assertThat(assertThrows(
                                    IllegalArgumentException.class,
                                    () -> DuckDbDirectPlanCompiler.termSql(plans, oneView))
                            .getMessage())
                    .contains("2 plan(s) and 1 view(s)");
        }

        @Test
        @DisplayName("rendering nothing at all is refused rather than producing an empty union")
        void termSql_refusesAnEmptySet() {
            List<DirectPlan> noPlans = List.of();
            List<String> noViews = List.of();

            assertThrows(IllegalArgumentException.class, () -> DuckDbDirectPlanCompiler.termSql(noPlans, noViews));
        }

        private static String golden(String resourceName) throws IOException {
            try (InputStream in = DuckDbDirectPlanCompilerTest.class.getResourceAsStream(GOLDEN_DIR + resourceName)) {
                assertThat(in)
                        .as("golden resource %s%s is missing", GOLDEN_DIR, resourceName)
                        .isNotNull();
                return new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
            }
        }
    }
}
