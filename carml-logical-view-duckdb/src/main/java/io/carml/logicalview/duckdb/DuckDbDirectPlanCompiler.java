package io.carml.logicalview.duckdb;

import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.GRAPH_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.GRAPH_TYPE_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.OBJECT_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.OBJECT_DATATYPE_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.OBJECT_LANG_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.OBJECT_TYPE_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.PREDICATE_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.SUBJECT_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.SUBJECT_TYPE_COL;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.TERM_TYPE_IRI;
import static io.carml.logicalview.duckdb.DuckDbDirectSerializer.TERM_TYPE_LITERAL;
import static java.util.stream.Collectors.joining;
import static org.jooq.impl.DSL.cast;
import static org.jooq.impl.DSL.castNull;
import static org.jooq.impl.DSL.field;
import static org.jooq.impl.DSL.inline;
import static org.jooq.impl.DSL.name;
import static org.jooq.impl.DSL.sql;

import io.carml.logicalview.directserialization.DedupPlan;
import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.Guard;
import io.carml.logicalview.directserialization.PomBranch;
import io.carml.logicalview.directserialization.TemplatePart;
import io.carml.logicalview.directserialization.TermRecipe;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.jooq.impl.SQLDataType;

/**
 * Renders a {@link DirectPlan} into the two queries the direct path runs: the term query feeding
 * {@link DuckDbDirectSerializer}'s column contract, and the aggregate that checks the plan's guards
 * against the data.
 *
 * <p>Every field a recipe reads must be a VARCHAR column of the compiled view. That is the plan's
 * contract, established by the planner's field-type oracle and not re-checked here: DuckDB's
 * {@code ||} coerces silently, so a typed column would produce its own string form rather than the
 * XSD canonical one the RML semantics require.
 *
 * <p>Term strings are spliced raw. Quoting, bracketing and N-Triples escaping belong to the
 * serializer, so that the SQL and Java output paths cannot drift apart one escape at a time.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
@SuppressWarnings("UnstableApiUsage")
final class DuckDbDirectPlanCompiler {

    private static final String GUARD_COLUMN_PREFIX = "guard_";

    /**
     * Each compiled view is bound once as a CTE and referenced by name from every branch that reads it.
     * Inlining it per branch instead would name the source once per branch, which reads as N passes over
     * the data. The index keeps the names apart when several mappings share one query.
     *
     * <p>The view query reaches jOOQ through {@code DSL.sql}, which reads {@code {...}} as its own
     * placeholder syntax — a view carrying an unquoted brace would lose it. No source handler emits one,
     * and the failure is a SQL syntax error rather than silent corruption, but that is why nothing here
     * may pre-process the query further.
     */
    private static final String VIEW_CTE_NAME_PREFIX = "carml_view_";

    private static final DSLContext CTX = DSL.using(SQLDialect.DUCKDB);

    private static final String NULL_VARCHAR = CTX.render(castNull(SQLDataType.VARCHAR));

    /**
     * Builds the term query for a single plan, which is the whole output only when the run has one
     * mapping.
     *
     * @see #termSql(List, List)
     */
    static String termSql(DirectPlan plan, String viewSql) {
        return termSql(List.of(plan), List.of(viewSql));
    }

    /**
     * Builds the term query for a whole mapping set: one {@code SELECT} per branch of every plan over
     * that plan's own view, all combined with {@code UNION ALL} under one {@code WITH} clause.
     *
     * <p>One query rather than one per mapping, because the output is one file: separate queries would
     * each need their own {@code COPY}, and a {@code COPY} appends nothing — it writes a file.
     *
     * @param plans the plans to render, in the order their statements should be produced
     * @param viewSqls the compiled view query per plan, positionally
     * @return the term query, producing all nine contract columns
     * @throws IllegalArgumentException if the lists disagree in size or are empty, if a plan asks for
     *     deduplication, or if a plan places a recipe in a position that cannot produce it
     */
    static String termSql(List<DirectPlan> plans, List<String> viewSqls) {
        requirePlansAndViews(plans, viewSqls);

        var ctes = IntStream.range(0, plans.size())
                .mapToObj(index -> "%s AS (%s)".formatted(viewCteName(index), viewSqls.get(index)))
                .collect(joining(",\n"));
        var union = IntStream.range(0, plans.size())
                .mapToObj(index -> planSql(plans.get(index), index))
                .collect(joining("\nUNION ALL\n"));

        return "WITH %s\n%s".formatted(ctes, union);
    }

    private static String planSql(DirectPlan plan, int index) {
        if (plan.dedup() != DedupPlan.NONE) {
            throw new IllegalArgumentException(
                    "Direct serialization can only run a plan that needs no deduplication, but this one asks for %s"
                            .formatted(plan.dedup()));
        }

        var subject = resourceExpression(plan.subject(), SUBJECT_COL);
        return plan.branches().stream()
                .map(branch -> branchSql(subject, branch, index))
                .collect(joining("\nUNION ALL\n"));
    }

    private static void requirePlansAndViews(List<DirectPlan> plans, List<String> viewSqls) {
        if (plans.isEmpty()) {
            throw new IllegalArgumentException("Direct serialization needs at least one plan to render");
        }
        if (plans.size() != viewSqls.size()) {
            throw new IllegalArgumentException("Every plan needs its own view query, but got %d plan(s) and %d view(s)"
                    .formatted(plans.size(), viewSqls.size()));
        }
    }

    /**
     * Builds the aggregate that counts, per guard, the rows whose value the guard rejects.
     *
     * <p>A row is counted whenever the guarded field itself is non-NULL, without regard for whether
     * the branch that reads it would have emitted a statement — so a row another field's NULL
     * excludes from the output can still cost a fallback.
     *
     * @param plan the plan whose guards to check
     * @param viewSql the compiled view query to check them against
     * @param index the plan's position in the run, which names its CTE
     * @return the aggregate query, one column per guard in {@link DirectPlan#guards()} order
     * @throws IllegalArgumentException if the plan carries no guards
     */
    static String guardCheckSql(DirectPlan plan, String viewSql, int index) {
        var guards = plan.guards();
        if (guards.isEmpty()) {
            throw new IllegalArgumentException("A plan without guards has nothing to check");
        }

        var counts = IntStream.range(0, guards.size())
                .mapToObj(guardIndex -> field(sql(guardViolationCount(guards.get(guardIndex))))
                        .as(name(GUARD_COLUMN_PREFIX + guardIndex)))
                .toList();

        return "WITH %s AS (%s)\n%s"
                .formatted(
                        viewCteName(index),
                        viewSql,
                        CTX.select(counts).from(sql(viewCteName(index))).getSQL());
    }

    private static String viewCteName(int index) {
        return VIEW_CTE_NAME_PREFIX + index;
    }

    /**
     * A guard's rejection is spelled out rather than left to three-valued logic: {@code NOT
     * regexp_matches(NULL, …)} is NULL and would not be counted either way, but stating the NULL case
     * saves the next reader from having to reconstruct that argument.
     */
    private static String guardViolationCount(Guard guard) {
        return "count(*) FILTER (WHERE %s IS NOT NULL AND NOT regexp_matches(%s, %s))"
                .formatted(
                        quotedCol(guard.fieldName()),
                        varcharCol(guard.fieldName()),
                        sqlString(guard.kind().getRegex()));
    }

    private static String branchSql(String subject, PomBranch branch, int viewIndex) {
        var object = objectColumns(branch.object());
        var graph = branch.graph()
                .map(recipe -> resourceExpression(recipe, GRAPH_COL))
                .orElse(NULL_VARCHAR);

        var columns = List.of(
                aliased(subject, SUBJECT_COL),
                aliased(sqlString(TERM_TYPE_IRI), SUBJECT_TYPE_COL),
                aliased(resourceExpression(branch.predicate(), PREDICATE_COL), PREDICATE_COL),
                aliased(object.expression(), OBJECT_COL),
                aliased(sqlString(object.termType()), OBJECT_TYPE_COL),
                aliased(object.language(), OBJECT_LANG_COL),
                aliased(object.datatype(), OBJECT_DATATYPE_COL),
                aliased(graph, GRAPH_COL),
                aliased(sqlString(TERM_TYPE_IRI), GRAPH_TYPE_COL));

        var select = CTX.select(columns).from(sql(viewCteName(viewIndex)));
        return branchCondition(branch)
                .map(condition -> select.where(sql(condition)).getSQL())
                .orElseGet(select::getSQL);
    }

    /**
     * What has to hold of a row for this branch to emit: every term-bearing field present, and — for the
     * companion branch of a nullable graph — the graph term absent.
     */
    private static Optional<String> branchCondition(PomBranch branch) {
        var clauses = Stream.concat(
                        nonNullCondition(branch.requiredNonNullFields()).stream(),
                        anyNullCondition(branch.anyNullFields()).stream())
                .toList();
        return clauses.isEmpty() ? Optional.empty() : Optional.of(String.join(" AND ", clauses));
    }

    /**
     * A template yields no term as soon as <em>any</em> reference it reads is absent, so the graph is
     * absent when at least one of its fields is NULL — a disjunction, not a conjunction.
     */
    private static Optional<String> anyNullCondition(Set<String> anyNullFields) {
        if (anyNullFields.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(anyNullFields.stream()
                .sorted()
                .map(fieldName -> "%s IS NULL".formatted(quotedCol(fieldName)))
                .collect(joining(" OR ", "(", ")")));
    }

    /**
     * RML yields no term for a NULL reference, and a statement missing a term is not emitted at all —
     * where a NULL left in the query would make the concatenated line NULL and write a counted blank
     * line. Fields are ordered so that the same plan always renders the same SQL.
     */
    private static Optional<String> nonNullCondition(Set<String> requiredNonNullFields) {
        if (requiredNonNullFields.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(requiredNonNullFields.stream()
                .sorted()
                .map(fieldName -> "%s IS NOT NULL".formatted(quotedCol(fieldName)))
                .collect(joining(" AND ")));
    }

    /** The columns describing one object: its value, its term type, and its language or datatype. */
    private record ObjectColumns(String expression, String termType, String language, String datatype) {}

    private static ObjectColumns objectColumns(TermRecipe recipe) {
        if (recipe instanceof TermRecipe.ConstantIri constantIri) {
            return new ObjectColumns(sqlString(constantIri.iri()), TERM_TYPE_IRI, NULL_VARCHAR, NULL_VARCHAR);
        }
        if (recipe instanceof TermRecipe.TemplateIri templateIri) {
            return new ObjectColumns(
                    templateExpression(templateIri.parts()), TERM_TYPE_IRI, NULL_VARCHAR, NULL_VARCHAR);
        }
        if (recipe instanceof TermRecipe.ConstantLiteral constantLiteral) {
            return literal(
                    sqlString(constantLiteral.lexicalForm()),
                    constantLiteral
                            .language()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR),
                    constantLiteral
                            .datatypeIri()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR));
        }
        if (recipe instanceof TermRecipe.TemplateLiteral templateLiteral) {
            return literal(
                    templateExpression(templateLiteral.parts()),
                    templateLiteral
                            .language()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR),
                    templateLiteral
                            .datatypeIri()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR));
        }
        if (recipe instanceof TermRecipe.ReferenceLiteral referenceLiteral) {
            return literal(
                    varcharCol(referenceLiteral.field()),
                    referenceLiteral
                            .language()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR),
                    referenceLiteral
                            .datatypeIri()
                            .map(DuckDbDirectPlanCompiler::sqlString)
                            .orElse(NULL_VARCHAR));
        }
        throw unknownRecipe(recipe);
    }

    private static ObjectColumns literal(String expression, String language, String datatypeIri) {
        return new ObjectColumns(expression, TERM_TYPE_LITERAL, language, datatypeIri);
    }

    /**
     * Subject, predicate and graph all hold an IRI. Nothing else can appear there: the planner refuses
     * every shape that would produce a blank node or a literal in one of these positions, which is
     * also why the term-type columns are constants.
     */
    private static String resourceExpression(TermRecipe recipe, String position) {
        if (recipe instanceof TermRecipe.ConstantIri constantIri) {
            return sqlString(constantIri.iri());
        }
        if (recipe instanceof TermRecipe.TemplateIri templateIri) {
            return templateExpression(templateIri.parts());
        }
        throw new IllegalArgumentException(
                "The %s position holds an IRI, but the plan puts %s there".formatted(position, recipe));
    }

    private static String templateExpression(List<TemplatePart> parts) {
        if (parts.isEmpty()) {
            return sqlString("");
        }
        return parts.stream().map(DuckDbDirectPlanCompiler::templatePart).collect(joining(" || "));
    }

    private static String templatePart(TemplatePart part) {
        if (part instanceof TemplatePart.Literal literal) {
            return sqlString(literal.text());
        }
        if (part instanceof TemplatePart.FieldRef fieldRef) {
            return varcharCol(fieldRef.field());
        }
        throw unknownRecipe(part);
    }

    private static IllegalArgumentException unknownRecipe(Object recipe) {
        return new IllegalArgumentException("Direct serialization cannot render %s"
                .formatted(recipe.getClass().getName()));
    }

    /**
     * Renders a Java string as a DuckDB string literal. A NUL is spliced in through {@code chr(0)}:
     * DuckDB's parser ends a quoted string at the first NUL byte, so a term carrying one would
     * otherwise fail the whole statement rather than be written.
     */
    private static String sqlString(String value) {
        if (value.indexOf('\0') < 0) {
            return CTX.render(inline(value));
        }
        return Arrays.stream(value.split("\0", -1))
                .map(part -> CTX.render(inline(part)))
                .collect(joining(" || chr(0) || "));
    }

    /** Every field is read as VARCHAR, which is also what keeps the union's branches type-compatible. */
    private static String varcharCol(String columnName) {
        return CTX.render(cast(field(name(columnName)), SQLDataType.VARCHAR));
    }

    private static String quotedCol(String columnName) {
        return CTX.render(field(name(columnName)));
    }

    private static Field<?> aliased(String expression, String columnName) {
        return field(sql(expression)).as(name(columnName));
    }
}
