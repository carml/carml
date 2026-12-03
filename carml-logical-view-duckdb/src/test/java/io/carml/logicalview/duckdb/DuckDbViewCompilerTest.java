package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.logicalview.DedupStrategy;
import io.carml.logicalview.EvaluationContext;
import io.carml.model.AbstractLogicalSource;
import io.carml.model.ChildMap;
import io.carml.model.DatabaseSource;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.FilePath;
import io.carml.model.FileSource;
import io.carml.model.ForeignKeyAnnotation;
import io.carml.model.FunctionExecution;
import io.carml.model.InclusionAnnotation;
import io.carml.model.IterableField;
import io.carml.model.Join;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.NotNullAnnotation;
import io.carml.model.ParentMap;
import io.carml.model.PrimaryKeyAnnotation;
import io.carml.model.ReferenceFormulation;
import io.carml.model.StructuralAnnotation;
import io.carml.model.Template;
import io.carml.model.TriplesMap;
import io.carml.model.UniqueAnnotation;
import io.carml.model.impl.CarmlTemplate;
import io.carml.vocab.Rdf;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DuckDbViewCompilerTest {

    // --- JSON source tests ---

    @Nested
    class JsonSource {

        @Test
        void compile_jsonSourceWithFields_producesIteratorPath() {
            // Per RML I/O spec, JSON sources without an explicit rml:iterator default to "$"
            // (the root JSON node). The default-iterator path uses json_extract + unnest with a
            // CASE for array vs. object roots.
            var view = createJsonView(
                    "people.json", null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("read_text('people.json')")
                    .contains("json_extract(content, '$')")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'name') \"name\"")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'age') \"age\"")
                    .contains("row_number() over () \"" + DuckDbViewCompiler.INDEX_COLUMN + "\"")
                    .contains("with \"view_source\" as (")
                    .contains("from \"view_source\"")
                    .doesNotContain("read_json_auto");
        }

        @Test
        void compile_jsonSourceWithIterator_producesJsonExtractUnnest() {
            var view = createJsonView("data.json", "$.items[*]", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("read_text('data.json')")
                    .contains("json_extract(content, '$.items[*]')")
                    .contains("unnest(")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'id') \"id\"");
        }

        @Test
        void compile_jsonSourceWithIterator_producesTypeCompanionColumn() {
            var view = createJsonView("data.json", "$.items[*]", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Type companion column should use json_type from the iterator column
            assertThat(sql).contains("json_type(\"view_source\".\"__iter\", 'id') \"id.__type\"");
        }

        @Test
        void compile_jsonSourceWithoutIterator_producesJsonTypeCompanion() {
            // Per RML I/O spec, the JSONPath default iterator is "$" (root). The iterator path
            // produces structurally typed companion columns via json_type, not the legacy
            // CAST(NULL AS VARCHAR) of the removed read_json_auto fallback.
            var view = createJsonView("data.json", null, Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_type(\"view_source\".\"__iter\", 'name') \"name.__type\"")
                    .doesNotContain("cast(null as varchar)");
        }

        @Test
        void compile_jsonSourceWithBlankIterator_defaultsToRootPath() {
            // Per RML I/O spec, blank iterators default to "$" the same as null iterators.
            var view = createJsonView("data.json", "   ", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("json_extract(content, '$')").doesNotContain("read_json_auto");
        }

        @Test
        void compile_jsonSourceWithoutIterator_defaultsToRootPath() {
            // Per RML I/O spec, JSONPath sources without an explicit rml:iterator default to "$".
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("json_extract(content, '$')").doesNotContain("read_json_auto");
        }

        @Test
        void compile_jsonIteratorWithTemplate_producesJsonExtractStringConcat() {
            var segment1 = new CarmlTemplate.ExpressionSegment(0, "$.first");
            var segment2 = new CarmlTemplate.TextSegment(" ");
            var segment3 = new CarmlTemplate.ExpressionSegment(1, "$.last");
            var template = mock(Template.class);
            lenient().when(template.getSegments()).thenReturn(List.of(segment1, segment2, segment3));

            var field = mock(ExpressionField.class);
            lenient().when(field.getFieldName()).thenReturn("full_name");
            lenient().when(field.getReference()).thenReturn(null);
            lenient().when(field.getTemplate()).thenReturn(template);

            var view = createJsonView("data.json", "$.people[*]", Set.of(field, expressionField("id", "$.id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.first')")
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.last')")
                    // DuckDB uses || for string concatenation
                    .contains("||")
                    .contains("\"full_name\"");
        }
    }

    // --- JSON iterator with filter tests ---

    @Nested
    class JsonIteratorWithFilter {

        @Test
        void compile_jsonIteratorWithEqualStrFilter_producesWhereClause() {
            var view = createJsonView(
                    "data.json", "$.people[?(@.name == 'alice')]", Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("read_text('data.json')")
                    .contains("where")
                    .contains("json_extract_string(\"__iter\", '$.name') = 'alice'");
        }

        @Test
        void compile_jsonIteratorWithGreaterThanFilter_producesWhereClause() {
            var view =
                    createJsonView("data.json", "$.items[?(@.price > 10)]", Set.of(expressionField("price", "price")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("where")
                    .contains("cast(json_extract_string(\"__iter\", '$.price') as double) > 1E1");
        }

        @Test
        void compile_jsonIteratorWithExistsFilter_producesIsNotNullClause() {
            var view = createJsonView("data.json", "$.items[?(@.type)]", Set.of(expressionField("type", "type")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("where").contains("json_extract(\"__iter\", '$.type') is not null");
        }

        @Test
        void compile_jsonIteratorWithRegexFilter_producesRegexpMatches() {
            var view = createJsonView(
                    "data.json", "$.items[?(@.name =~ /^test/)]", Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("where")
                    .contains("regexp_matches(json_extract_string(\"__iter\", '$.name'), '^test')");
        }

        @Test
        void compile_jsonIteratorWithEqualNumFilter_producesWhereClause() {
            var view =
                    createJsonView("data.json", "$.items[?(@.count == 5)]", Set.of(expressionField("count", "count")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("where")
                    .contains("cast(json_extract_string(\"__iter\", '$.count') as double) = 5E0");
        }

        @Test
        void compile_jsonIteratorWithEqualBoolFilter_producesWhereClause() {
            var view = createJsonView(
                    "data.json", "$.items[?(@.active == true)]", Set.of(expressionField("active", "active")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("where")
                    .contains("cast(json_extract_string(\"__iter\", '$.active') as boolean) = true");
        }

        @Test
        void compile_jsonIteratorWithLessThanFilter_producesWhereClause() {
            var view =
                    createJsonView("data.json", "$.items[?(@.price < 20)]", Set.of(expressionField("price", "price")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("where")
                    .contains("cast(json_extract_string(\"__iter\", '$.price') as double) < 2E1");
        }
    }

    // --- CSV source tests ---

    @Nested
    class CsvSource {

        @Test
        void compile_csvSource_producesReadCsvAllVarchar() {
            var view = createCsvView("data.csv", Set.of(expressionField("col1", "column1")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("read_csv('data.csv'")
                    .contains("all_varchar = true")
                    .contains("\"column1\" \"col1\"");
        }
    }

    // --- Parquet detection tests ---

    @Nested
    class ParquetDetection {

        @Test
        void compile_jsonSourceWithParquetExtension_producesReadParquet() {
            var view = createJsonView("data.parquet", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("read_parquet('data.parquet')").doesNotContain("read_json_auto");
        }

        @Test
        void compile_csvSourceWithParquetExtension_producesReadParquet() {
            var view = createCsvView("data.parq", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("read_parquet('data.parq')").doesNotContain("read_csv(");
        }
    }

    // --- SQL source tests ---

    @Nested
    class SqlSource {

        @Test
        void compile_sqlSourceWithQuery_producesSubquery() {
            var view = createSqlViewWithQuery(
                    "SELECT id, name FROM users", Set.of(expressionField("id", "id"), expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("(SELECT id, name FROM users)");
        }

        @Test
        void compile_sqlSourceWithTableName_producesTableReference() {
            var view = createSqlViewWithTable("users", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("from \"users\"");
        }

        @Test
        void compile_sqlSourceWithDatabaseSourceFallback_producesSubquery() {
            var dbSource = mock(DatabaseSource.class);
            when(dbSource.getQuery()).thenReturn("SELECT * FROM orders");

            var view = createSqlViewWithDatabaseSource(dbSource, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("(SELECT * FROM orders)");
        }

        @Test
        void compile_sqlSource_producesTypeofTypeCompanion() {
            var view = createSqlViewWithQuery(
                    "SELECT id, name FROM users", Set.of(expressionField("id", "id"), expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // SQL sources should use typeof() for type companions, not CAST(NULL AS VARCHAR)
            assertThat(sql)
                    .contains("typeof(\"view_source\".\"id\") \"id.__type\"")
                    .contains("typeof(\"view_source\".\"name\") \"name.__type\"")
                    .doesNotContain("cast(null as varchar)");
        }
    }

    // --- Column projection tests ---

    @Nested
    class ColumnProjection {

        @Test
        void compile_withProjectedFields_selectsOnlyProjectedFields() {
            var view = createJsonView(
                    "data.json",
                    null,
                    Set.of(
                            expressionField("name", "name"),
                            expressionField("age", "age"),
                            expressionField("email", "email")));
            var context = EvaluationContext.withProjectedFields(Set.of("name"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'name') \"name\"")
                    .doesNotContain("json_extract_string(\"view_source\".\"__iter\", 'age') \"age\"")
                    .doesNotContain("json_extract_string(\"view_source\".\"__iter\", 'email') \"email\"");
        }

        @Test
        void compile_withEmptyProjectedFields_selectsAllFields() {
            var view = createJsonView(
                    "data.json", null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'name') \"name\"")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'age') \"age\"");
        }
    }

    // --- Dedup strategy tests ---

    @Nested
    class Deduplication {

        @Test
        void compile_withNoneDedupStrategy_omitsDistinct() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).doesNotContain("select distinct").doesNotContain("\"deduped\"");
        }

        @Test
        void compile_withExactDedupStrategy_usesDistinctCte() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("\"deduped\" as (")
                    .contains("select distinct")
                    .contains("from \"deduped\"")
                    // ROW_NUMBER assigned after dedup in the outer SELECT
                    .contains("select *, row_number() over () \"__idx\"");
        }

        @Test
        void compile_withSimpleEqualityDedupStrategy_usesDistinctCte() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.simpleEquality(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("\"deduped\" as (").contains("select distinct");
        }
    }

    // --- Limit tests ---

    @Nested
    class Limiting {

        @Test
        void compile_withLimit_appendsLimitClause() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.withProjectedFieldsAndLimit(Set.of(), 100L);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("limit 100");
        }

        @Test
        void compile_withoutLimit_omitsLimitClause() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).doesNotContain("limit");
        }
    }

    // --- Index column tests ---

    @Nested
    class IndexColumn {

        @Test
        void compile_alwaysIncludesIndexColumn() {
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("row_number() over () \"__idx\"");
        }
    }

    // --- Template expression tests ---

    @Nested
    class TemplateExpression {

        @Test
        void compile_fieldWithSingleSegmentTemplate_producesColumnReference() {
            var template = CarmlTemplate.of(List.of(new CarmlTemplate.ExpressionSegment(0, "id")));

            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("identifier");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(template);

            var view = createJsonView("data.json", null, Set.of(field));
            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            // Default-iterator JSONPath: template segment is extracted via json_extract_string.
            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'id')")
                    .contains("\"identifier\"")
                    .doesNotContain("||");
        }

        @Test
        void compile_fieldWithTemplate_producesConcatenation() {
            var template = CarmlTemplate.of(List.of(
                    new CarmlTemplate.TextSegment("http://example.org/"),
                    new CarmlTemplate.ExpressionSegment(0, "id")));

            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("uri");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(template);

            var view = createJsonView("data.json", null, Set.of(field));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("'http://example.org/'")
                    .contains("||")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'id')")
                    .contains("\"uri\"");
        }
    }

    // --- Constant expression tests ---

    @Nested
    class ConstantExpression {

        @Test
        void compile_fieldWithConstant_producesLiteral() {
            var constantValue = SimpleValueFactory.getInstance().createLiteral("fixed_value");

            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("status");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(null);
            when(field.getConstant()).thenReturn(constantValue);

            var view = createJsonView("data.json", null, Set.of(field));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("'fixed_value' \"status\"");
        }
    }

    // --- Error handling tests ---

    @Nested
    class ErrorHandling {

        @Test
        void compile_noReferenceFormulation_throwsIllegalArgumentException() {
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(null);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);

            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_xpathReferenceFormulation_throwsIllegalArgumentException() {
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.XPath);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);

            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_fileSourceWithNullUrl_throwsIllegalArgumentException() {
            var fileSource = mock(FileSource.class);
            when(fileSource.getUrl()).thenReturn(null);

            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.JsonPath);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
            when(logicalSource.getSource()).thenReturn(fileSource);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);

            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_nullSource_throwsIllegalArgumentException() {
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.JsonPath);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
            when(logicalSource.getSource()).thenReturn(null);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);

            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_unsupportedViewOnType_throwsIllegalArgumentException() {
            var unknownTarget = mock(AbstractLogicalSource.class);
            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(unknownTarget);
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_unknownReferenceFormulation_throwsIllegalArgumentException() {
            var unknownIri = SimpleValueFactory.getInstance().createIRI("http://example.org/unknown");
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(unknownIri);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_fieldWithFunctionValue_skipsFieldForSourceFallback() {
            // The default-iterator JSONPath strategy supports per-row source-evaluation fallback
            // (sourceEvaluationColumn() is non-empty), so function-based fields are skipped
            // during SQL compilation rather than failing the entire view.
            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("computed");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(null);
            when(field.getConstant()).thenReturn(null);
            when(field.getFunctionValue()).thenReturn(mock(TriplesMap.class));

            var view = createJsonView("data.json", null, Set.of(field));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Field is omitted from the projection — no "computed" alias appears.
            assertThat(sql).doesNotContain("\"computed\"");
        }

        @Test
        void compile_fieldWithFunctionExecution_skipsFieldForSourceFallback() {
            // Same source-fallback path as compile_fieldWithFunctionValue_skipsFieldForSourceFallback.
            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("computed");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(null);
            when(field.getConstant()).thenReturn(null);
            when(field.getFunctionValue()).thenReturn(null);
            when(field.getFunctionExecution()).thenReturn(mock(FunctionExecution.class));

            var view = createJsonView("data.json", null, Set.of(field));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).doesNotContain("\"computed\"");
        }

        @Test
        void compile_fieldWithNoExpression_throwsIllegalArgumentException() {
            var field = mock(ExpressionField.class);
            when(field.getFieldName()).thenReturn("broken");
            when(field.getReference()).thenReturn(null);
            when(field.getTemplate()).thenReturn(null);
            when(field.getConstant()).thenReturn(null);
            when(field.getFunctionValue()).thenReturn(null);
            when(field.getFunctionExecution()).thenReturn(null);

            var view = createJsonView("data.json", null, Set.of(field));
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_sqlSourceWithNoQueryOrTable_throwsIllegalArgumentException() {
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Rdb);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn(null);
            when(logicalSource.getSource()).thenReturn(null);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);

            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_iterableFieldWithNullIterator_throwsIllegalArgumentException() {
            var nestedField = expressionField("item_type", "type");
            var iterableField = iterableField("items", null, Set.of(nestedField));
            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_iterableNestedFieldWithNoReference_throwsUnsupportedOperationException() {
            var nestedField = mock(ExpressionField.class);
            when(nestedField.getFieldName()).thenReturn("item_type");
            when(nestedField.getReference()).thenReturn(null);
            var iterableField = iterableField("items", "$.items[*]", Set.of(nestedField));
            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.defaults();

            assertThrows(UnsupportedOperationException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_joinWithNoConditions_throwsIllegalArgumentException() {
            var parentView = createJsonView("departments.json", null, Set.of(expressionField("dept_id", "id")));
            var viewJoin = logicalViewJoin(parentView, Set.of(), Set.of(expressionField("dept_name", "name")));
            var view = createJsonViewWithJoins(
                    "employees.json", null, Set.of(expressionField("name", "name")), Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }
    }

    // --- FilePath source tests ---

    @Nested
    class FilePathSource {

        @Test
        void compile_filePathSource_resolvesPath() {
            var fields = Set.<Field>of(expressionField("id", "id"));

            var filePath = mock(FilePath.class);
            when(filePath.getPath()).thenReturn("data/people.json");

            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.JsonPath);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
            when(logicalSource.getSource()).thenReturn(filePath);
            when(logicalSource.getIterator()).thenReturn(null);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);
            when(view.getFields()).thenReturn(fields);
            lenient().when(view.getResourceName()).thenReturn("testView");

            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("read_text('data/people.json')").contains("json_extract(content, '$')");
        }
    }

    // --- SQL escaping tests ---

    @Nested
    class SqlEscaping {

        @Test
        void compile_fieldReferenceWithSpecialChars_escapesDoubleQuotes() {
            // Field references containing double quotes: rejected by the JSONPath validator since
            // the syntax is invalid (quoted identifiers are not legal in bare references).
            var view = createJsonView("data.json", null, Set.of(expressionField("col", "my\"column")));
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_filePathWithSingleQuote_escapesSingleQuotes() {
            var view = createJsonView("data's.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("read_text('data''s.json')");
        }

        @Test
        void compile_fieldNameWithSpecialChars_quotesAlias() {
            var view = createJsonView("data.json", null, Set.of(expressionField("my-field", "ref")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("'ref') \"my-field\"");
        }

        @Test
        void compile_fieldNameWithAlphanumericChars_unquotedAlias() {
            var view = createJsonView("data.json", null, Set.of(expressionField("myField_1", "ref")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // The reference is now extracted via json_extract_string with the bare key name.
            assertThat(sql).contains("'ref'").contains("myField_1");
        }
    }

    // --- Combined features tests ---

    @Nested
    class CombinedFeatures {

        @Test
        void compile_withDistinctAndLimit_includesBoth() {
            var view = createJsonView(
                    "data.json", null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), 100L);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("\"deduped\" as (")
                    .contains("select distinct")
                    .contains("limit 100")
                    .contains("select *, row_number() over () \"__idx\"");
        }

        @Test
        void compile_withProjectionAndLimit_selectsProjectedFieldsAndLimits() {
            var view = createJsonView(
                    "data.json",
                    null,
                    Set.of(
                            expressionField("name", "name"),
                            expressionField("age", "age"),
                            expressionField("email", "email")));
            var context = EvaluationContext.withProjectedFieldsAndLimit(Set.of("name", "email"), 50L);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'name') \"name\"")
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'email') \"email\"")
                    .doesNotContain("'age') \"age\"")
                    .contains("limit 50");
        }
    }

    // --- RML vocabulary variant tests ---

    @Nested
    class RmlVocabularyVariants {

        @Test
        void compile_rmlJsonPathFormulation_producesIteratorPath() {
            // JSON sources without an explicit iterator default to "$" per the RML I/O spec,
            // applied uniformly to both the `ql:JSONPath` and `rml:JSONPath` formulations.
            var view = createViewWithRefFormulation(Rdf.Rml.JsonPath, "data.json", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract(content, '$')")
                    .contains("read_text('data.json')")
                    .doesNotContain("read_json_auto");
        }

        @Test
        void compile_rmlSQL2008TableFormulation_producesSqlSource() {
            var view = createSqlViewWithQueryAndFormulation(
                    Rdf.Rml.SQL2008Table, null, "users", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("from \"users\"");
        }

        @Test
        void compile_rmlSQL2008QueryFormulation_producesSqlSource() {
            var view = createSqlViewWithQueryAndFormulation(
                    Rdf.Rml.SQL2008Query, "SELECT * FROM people", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("(SELECT * FROM people)");
        }

        @Test
        void compile_rmlXPathFormulation_throwsIllegalArgumentException() {
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Rml.XPath);

            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);

            var view = mock(LogicalView.class);
            when(view.getViewOn()).thenReturn(logicalSource);
            var context = EvaluationContext.defaults();

            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_rmlCsvFormulation_producesReadCsvAllVarchar() {
            var view = createViewWithRefFormulation(Rdf.Rml.Csv, "data.csv", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("read_csv('data.csv'").contains("all_varchar = true");
        }
    }

    // --- SQL structure verification ---

    @Nested
    class SqlStructure {

        @Test
        void compile_producesWellFormedCte() {
            // The default-iterator path (root path "$") produces an UNNEST over a CASE that
            // handles both array-rooted documents (expand into one row per element) and
            // object-rooted documents (single row), matching the reactive resolver's behavior.
            // The "name.#" ordinal companion is suppressed from SQL because for top-level scalar
            // references it is structurally always 0 — the evaluator synthesizes it Java-side.
            var view = createJsonView("people.json", null, Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            var rootIteratorSource = """
                    (select unnest(case when json_type(content, '$') = 'ARRAY'\
                     then cast(json_extract(content, '$') as JSON[])\
                     else list_value(json_extract(content, '$')) end)\
                     as "__iter" from read_text('people.json'))\
                    """;
            var expected = """
                    with "view_source" as (\
                    select *, row_number() over () "__idx" from %s\
                    ) select json_extract_string("view_source"."__iter", 'name') "name", \
                    json_type("view_source"."__iter", 'name') "name.__type", \
                    "view_source"."__idx", \
                    "view_source"."__iter" "__iter" \
                    from "view_source"\
                    """.formatted(rootIteratorSource);

            assertThat(sql).isEqualTo(expected);
        }

        @Test
        void compile_withDistinctAndLimit_producesCorrectStructure() {
            // The "name.#" ordinal companion is suppressed from SQL (synthesized Java-side); the
            // type companion is retained because JSON's json_type() carries information.
            var view = createJsonView("people.json", null, Set.of(expressionField("name", "name")));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), 10L);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            var rootIteratorSource = "(select unnest(case when json_type(content, '$') = 'ARRAY'"
                    + " then cast(json_extract(content, '$') as JSON[])"
                    + " else list_value(json_extract(content, '$')) end)"
                    + " as \"__iter\" from read_text('people.json'))";
            var expected = "with \"view_source\" as ("
                    + "select *, row_number() over () \"__idx\" from " + rootIteratorSource
                    + "), \"deduped\" as ("
                    + "select distinct json_extract_string(\"view_source\".\"__iter\", 'name') \"name\", "
                    + "json_type(\"view_source\".\"__iter\", 'name') \"name.__type\" "
                    + "from \"view_source\""
                    + ") select *, "
                    + "row_number() over () \"__idx\" "
                    + "from \"deduped\" "
                    + "limit 10";

            assertThat(sql).isEqualTo(expected);
        }
    }

    // --- Multi-valued ExpressionField compilation tests ---

    @Nested
    class MultiValuedExpressionFieldCompilation {

        @Test
        void compile_multiValuedExpressionField_producesUnnestExpansion() {
            var view = createJsonView("data.json", "$.people[*]", Set.of(expressionField("item", "$.items[*]")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Multi-valued field should use LATERAL UNNEST
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    // Value extraction from unnested element
                    .contains("json_extract_string(\"item\".\"unnest\", '$') \"item\"")
                    // Ordinal column
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_singleValuedExpressionField_producesOrdinalCompanion() {
            var view = createJsonView("data.json", "$.people[*]", Set.of(expressionField("name", "$.name")));
            var context = EvaluationContext.defaults();

            var compiled = DuckDbViewCompiler.compile(view, context);

            // The single-valued reference field's value column is in SQL as usual.
            assertThat(compiled.sql())
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"name\"")
                    // The ".#" ordinal companion is not projected — it is structurally always 0 and the
                    // evaluator synthesizes it Java-side. The compiled view exposes the field name so the
                    // evaluator knows to populate values.put("name.#", 0L).
                    .doesNotContain("cast(0 as bigint) \"name.#\"");
            assertThat(compiled.syntheticScalarOrdinalFields()).isEqualTo(Set.of("name"));
        }

        @Test
        void compile_mixedSingleAndMultiValuedFields_producesCorrectSql() {
            var nameField = expressionField("name", "$.name");
            var itemField = expressionField("item", "$.items[*]");

            var fields = new LinkedHashSet<Field>();
            fields.add(nameField);
            fields.add(itemField);

            var view = createJsonViewWithFields("data.json", "$.people[*]", fields);
            var context = EvaluationContext.defaults();

            var compiled = DuckDbViewCompiler.compile(view, context);

            // Single-valued field's value column is projected; its ".#" ordinal is suppressed
            // (synthesized Java-side via syntheticScalarOrdinalFields).
            assertThat(compiled.sql()).contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"name\"");
            assertThat(compiled.sql()).doesNotContain("cast(0 as bigint) \"name.#\"");
            assertThat(compiled.syntheticScalarOrdinalFields()).isEqualTo(Set.of("name"));
            // Multi-valued field still uses real UNNEST ordinals; those are NOT synthesized.
            assertThat(compiled.sql()).contains("LATERAL");
            assertThat(compiled.sql()).contains("json_extract_string(\"item\".\"unnest\", '$') \"item\"");
            assertThat(compiled.sql()).contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_joinFieldProjectsOrdinal() {
            var parentView = createJsonView(
                    "items.json", null, Set.of(expressionField("item_id", "id"), expressionField("value", "value")));

            var joinField = expressionField("parent_value", "value");
            var joinCond = joinCondition("item_id", "item_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "main.json", null, Set.of(expressionField("name", "name")), Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Join projected field's value column is selected from the parent subquery as usual.
            assertThat(sql)
                    .contains("\"parent_0\".\"value\" \"parent_value\"")
                    // The parent's "value.#" ordinal column was suppressed at parent-compile time, so the
                    // join synthesizes the equivalent constant zero inline rather than selecting a missing
                    // column. The ".#" ordinal alias on the child side stays the same.
                    .contains("cast(0 as bigint) \"parent_value.#\"")
                    .doesNotContain("\"parent_0\".\"value.#\"")
                    // The parent's JSON strategy DOES project a meaningful "value.__type" column, so the
                    // join still selects it as before.
                    .contains("\"parent_0\".\"value.__type\" \"parent_value.__type\"");
        }

        @Test
        void compile_multiValuedExpressionFieldWithFilter_producesFilteredUnnest() {
            var view = createJsonView(
                    "data.json", "$.people[*]", Set.of(expressionField("item", "$.items[?(@.active==true)]")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // The UNNEST should use the normalized basePath ($.items[*]), not the raw filter path
            assertThat(sql)
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    // A WHERE clause should apply the filter condition on the "unnest" column
                    .contains("WHERE")
                    .contains("cast(json_extract_string(\"unnest\", '$.active') as boolean) = true")
                    // Ordinals should be recomputed after filtering
                    .contains("row_number() over()")
                    // Value extraction and ordinal projection should still work
                    .contains("json_extract_string(\"item\".\"unnest\", '$') \"item\"")
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_multiValuedExpressionField_wrapsLateralWithEmptyPreservingFallback() {
            // When the multi-valued reference resolves to an empty array for a given parent row,
            // the comma-cross-joined LATERAL would otherwise drop the parent row entirely. The
            // compiler emits a UNION ALL fallback that injects a single (NULL, 0) sentinel row
            // when NOT EXISTS detects an empty inner result, preserving the parent row so
            // triples that depend only on other fields (or on join projections) survive.
            var view = createJsonView("data.json", "$.people[*]", Set.of(expressionField("item", "$.items[*]")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Standard array unnest body is still emitted (unchanged correlation to view_source).
            assertThat(sql)
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    // Empty-preservation fallback: UNION ALL emits a NULL sentinel row, gated by NOT
                    // EXISTS so it only fires when the inner unnest produces zero rows.
                    .contains("UNION ALL")
                    .contains("SELECT NULL AS \"unnest\", 0 AS \"__ord\"")
                    .contains("WHERE NOT EXISTS")
                    .contains("\"_empty_check\"");
        }

        @Test
        void compile_multiValuedExpressionFieldWithFilter_wrapsLateralWithEmptyPreservingFallback() {
            // Filter expressions can produce zero surviving rows even from a non-empty parent
            // array; the empty-preserving wrap covers this case too.
            var view = createJsonView(
                    "data.json", "$.people[*]", Set.of(expressionField("item", "$.items[?(@.active==true)]")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("UNION ALL")
                    .contains("SELECT NULL AS \"unnest\", 0 AS \"__ord\"")
                    .contains("WHERE NOT EXISTS")
                    .contains("\"_empty_check\"");
        }

        @Test
        void compile_multiValuedExpressionFieldWithBracketKey_skipsEmptyPreservingFallback() {
            // JSON bracket-quoted single-key references (e.g., $['Country Code']) are analyzed
            // as a name-union with one name. Because name unions emit a fixed positive number
            // of rows per parent, the inner LATERAL never produces zero rows and the
            // empty-preservation fallback would only introduce optimizer-driven row reordering
            // without changing semantics. The compiler therefore skips the wrap.
            var view =
                    createJsonView("data.json", "$.countries[*]", Set.of(expressionField("code", "$['Country Code']")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // The plain LATERAL with list_value(...) emission is preserved unchanged — no
            // UNION ALL fallback is added for this always-non-empty path.
            assertThat(sql).contains("LATERAL").doesNotContain("\"_empty_check\"");
        }
    }

    // --- Scaffolding-column trimming tests ---

    @Nested
    class ScaffoldingTrim {

        @Test
        void compile_csvScalarReference_doesNotEmitOrdinalScaffolding() {
            // CSV is a column-based source with TypeCompanionMode.NONE, so both the constant
            // ordinal column and the constant-NULL type column carry no information and are
            // suppressed. The "name" value column is still projected as usual.
            var view = createCsvView("data.csv", Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("\"name\" \"name\"")
                    .doesNotContain("cast(0 as bigint) \"name.#\"")
                    .doesNotContain("cast(null as varchar) \"name.__type\"");
        }

        @Test
        void compile_csvScalarReference_compiledViewExposesSyntheticOrdinal() {
            var view = createCsvView("data.csv", Set.of(expressionField("name", "name")));
            var context = EvaluationContext.defaults();

            var compiled = DuckDbViewCompiler.compile(view, context);

            // The evaluator uses this set to synthesize values.put("name.#", 0L) per iteration.
            assertThat(compiled.syntheticScalarOrdinalFields()).isEqualTo(Set.of("name"));
        }

        @Test
        void compile_jsonScalarReference_emitsTypeCompanion() {
            // JSON sources provide natural type info via json_type(), so the type companion is
            // retained even though the constant ordinal column is suppressed.
            var view = createJsonView("data.json", "$.items[*]", Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var compiled = DuckDbViewCompiler.compile(view, context);

            assertThat(compiled.sql()).doesNotContain("cast(0 as bigint) \"id.#\"");
            assertThat(compiled.sql()).contains("json_type(\"view_source\".\"__iter\", 'id') \"id.__type\"");
            assertThat(compiled.syntheticScalarOrdinalFields()).isEqualTo(Set.of("id"));
        }

        @Test
        void compile_iterableField_emitsRealOrdinal() {
            // IterableField ordinals come from UNNEST and are NOT structurally constant, so the
            // suppression must not apply to them. The "item.#" projection from the LATERAL
            // subquery's __ord column is preserved, and the field is NOT added to the synthesized
            // set.
            var nestedField = expressionField("name", "$.name");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedField));
            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.defaults();

            var compiled = DuckDbViewCompiler.compile(view, context);

            assertThat(compiled.sql()).contains("\"item\".\"__ord\" \"item.#\"");
            assertThat(compiled.syntheticScalarOrdinalFields()).doesNotContain("item");
        }
    }

    // --- IterableField / UNNEST compilation tests ---

    @Nested
    class IterableFieldCompilation {

        @Test
        void compile_iterableFieldWithFilteredIterator_passesFilterToDuckDb() {
            var nestedField = expressionField("item_name", "$.name");
            var iterableField = iterableField("item", "$.items[?(@.active==true)]", Set.of(nestedField));

            var view = createJsonViewWithFields("data.json", "$.people[*]", Set.of(iterableField));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // The raw JSONPath with filter should be passed through to DuckDB
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("json_extract(\"view_source\".\"__iter\", '$.items[?(@.active==true)]')")
                    // Nested field extraction and ordinal
                    .contains("json_extract_string(\"item\".\"unnest\", '$.name') \"item.item_name\"")
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_iterableFieldWithNestedExpressionFields_producesUnnest() {
            var nestedField = expressionField("item_type", "$.type");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedField));

            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_iterableFieldWithMultipleNestedFields_producesUnnest() {
            var nestedType = expressionField("item_type", "$.type");
            var nestedName = expressionField("item_name", "$.name");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedType, nestedName));

            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    .contains("json_extract_string(\"item\".\"unnest\", '$.name') \"item.item_name\"")
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_mixedExpressionAndIterableFields_producesCorrectSql() {
            var topLevelField = expressionField("person_name", "$.name");
            var nestedField = expressionField("item_type", "$.type");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedField));

            // Use LinkedHashSet to preserve order for deterministic assertion
            var fields = new LinkedHashSet<Field>();
            fields.add(topLevelField);
            fields.add(iterableField);

            var view = createJsonViewWithFields("data.json", null, fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Top-level expression field on the default-iterator path
            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"person_name\"")
                    // UNNEST for iterable field via LATERAL subquery
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    // Nested field qualified by unnest alias
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    // Ordinal column
                    .contains("\"item\".\"__ord\" \"item.#\"")
                    // FROM clause has both view_source and LATERAL
                    .contains("from \"view_source\", LATERAL");
        }

        @Test
        void compile_iterableFieldWithProjection_selectsOnlyProjectedNestedFields() {
            var nested1 = expressionField("item_type", "$.type");
            var nested2 = expressionField("item_name", "$.name");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nested1, nested2));

            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.withProjectedFields(Set.of("item.item_type"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    .contains("\"item\".\"__ord\" \"item.#\"")
                    .doesNotContain("'$.name') \"item.item_name\"");
        }

        @Test
        void compile_iterableFieldWithDedup_producesUnnestInDistinctCte() {
            var nestedField = expressionField("item_type", "$.type");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedField));

            var view = createJsonViewWithFields("data.json", null, Set.of(iterableField));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("\"deduped\" as (")
                    .contains("select distinct")
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    .contains("\"item\".\"__ord\" \"item.#\"");
        }

        @Test
        void compile_jsonIteratorWithIterableField_producesNestedTypeCompanion() {
            var nestedField = expressionField("contact_phone", "$.phone");
            var iterable = iterableField("contacts", "$.contacts[*]", Set.of(nestedField));

            var fields = new LinkedHashSet<Field>();
            fields.add(expressionField("name", "$.name"));
            fields.add(iterable);

            var view = createJsonViewWithFields("data.json", "$.people[*]", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Top-level field type companion uses json_type from __iter
            assertThat(sql)
                    .contains("json_type(\"view_source\".\"__iter\", '$.name') \"name.__type\"")
                    // Nested iterable field type companion uses json_type from unnest
                    .contains("json_type(\"contacts\".\"unnest\", '$.phone') \"contacts.contact_phone.__type\"");
        }

        @Test
        void compile_jsonIteratorWithIterableField_producesJsonExtractUnnest() {
            var nestedField = expressionField("contact_phone", "$.phone");
            var iterable = iterableField("contacts", "$.contacts[*]", Set.of(nestedField));

            var fields = new LinkedHashSet<Field>();
            fields.add(expressionField("name", "$.name"));
            fields.add(iterable);

            var view = createJsonViewWithFields("data.json", "$.people[*]", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Source uses read_text + json_extract + unnest for iterator
            assertThat(sql)
                    .contains("read_text('data.json')")
                    .contains("json_extract(content, '$.people[*]')")
                    // Top-level field uses json_extract_string from __iter
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"name\"")
                    // Iterable field uses LATERAL subquery with json_extract and ordinals
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.contacts[*]'))")
                    // Nested field uses json_extract_string from unnest field
                    .contains("json_extract_string(\"contacts\".\"unnest\", '$.phone') \"contacts.contact_phone\"")
                    // Ordinal column for iterable field index
                    .contains("\"contacts\".\"__ord\" \"contacts.#\"");
        }
    }

    // --- LogicalViewJoin / SQL JOIN compilation tests ---

    @Nested
    class JoinCompilation {

        @Test
        void compile_leftJoinWithSingleCondition_producesLeftJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCondition = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json", null, Set.of(expressionField("emp_name", "name")), Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("left outer join")
                    .contains("\"parent_0\"")
                    .contains("\"view_source\".\"dept_id\" = \"parent_0\".\"dept_id\"")
                    .contains("\"parent_0\".\"dept_name\" \"department_name\"");
        }

        @Test
        void compile_innerJoinWithSingleCondition_producesInnerJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCondition = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json", null, Set.of(expressionField("emp_name", "name")), Set.of(), Set.of(viewJoin));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("join (")
                    .doesNotContain("left outer join")
                    .contains("\"parent_0\"")
                    .contains("\"view_source\".\"dept_id\" = \"parent_0\".\"dept_id\"");
        }

        @Test
        void compile_multipleJoinConditions_producesCompoundOnClause() {
            var parentView = createJsonView(
                    "details.json", null, Set.of(expressionField("id", "id"), expressionField("region", "region")));

            var joinField = expressionField("detail_region", "region");
            var condition1 = joinCondition("id", "id");
            var condition2 = joinCondition("region", "region");
            var viewJoin = logicalViewJoin(parentView, Set.of(condition1, condition2), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "main.json", null, Set.of(expressionField("name", "name")), Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Both conditions should appear in the ON clause
            assertThat(sql)
                    .contains("\"view_source\".\"id\" = \"parent_0\".\"id\"")
                    .contains("\"view_source\".\"region\" = \"parent_0\".\"region\"")
                    // They should be ANDed together
                    .contains("and");
        }

        @Test
        void compile_joinWithProjectedFields_selectsJoinFields() {
            var parentView = createJsonView(
                    "countries.json",
                    null,
                    Set.of(expressionField("code", "code"), expressionField("country_name", "name")));

            var projectedField1 = expressionField("country_code", "code");
            var projectedField2 = expressionField("country_name", "country_name");
            var joinCondition = joinCondition("country_code", "code");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition), Set.of(projectedField1, projectedField2));

            var view = createJsonViewWithJoins(
                    "cities.json", null, Set.of(expressionField("city_name", "name")), Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("\"parent_0\".\"code\" \"country_code\"")
                    .contains("\"parent_0\".\"country_name\" \"country_name\"");
        }

        @Test
        void compile_multipleJoins_producesMultipleJoinClauses() {
            var parentView1 = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));
            var parentView2 = createJsonView(
                    "offices.json",
                    null,
                    Set.of(expressionField("office_id", "id"), expressionField("office_city", "city")));

            var joinField1 = expressionField("department_name", "dept_name");
            var joinCondition1 = joinCondition("dept_id", "dept_id");
            var viewJoin1 = logicalViewJoin(parentView1, Set.of(joinCondition1), Set.of(joinField1));

            var joinField2 = expressionField("office_city", "office_city");
            var joinCondition2 = joinCondition("office_id", "office_id");
            var viewJoin2 = logicalViewJoin(parentView2, Set.of(joinCondition2), Set.of(joinField2));

            // Use LinkedHashSet to preserve ordering for deterministic aliases
            var leftJoins = new LinkedHashSet<LogicalViewJoin>();
            leftJoins.add(viewJoin1);
            leftJoins.add(viewJoin2);

            var view = createJsonViewWithJoins(
                    "employees.json", null, Set.of(expressionField("emp_name", "name")), leftJoins, Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Two left joins with sequential parent aliases
            assertThat(sql)
                    .contains("\"parent_0\"")
                    .contains("\"parent_1\"")
                    .contains("\"parent_0\".\"dept_name\" \"department_name\"")
                    .contains("\"parent_1\".\"office_city\" \"office_city\"");
        }

        @Test
        void compile_jsonIteratorWithJoin_producesJsonExtractStringForJoinCondition() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            // Child uses JSON with iterator, including dept_id field for join resolution
            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("emp_name", "$.name"), expressionField("dept_id", "$.dept_id")),
                    Set.of(viewJoin),
                    Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Source uses json_extract for iterator
            assertThat(sql)
                    .contains("read_text('employees.json')")
                    .contains("json_extract(content, '$.employees[*]')")
                    // Top-level field uses json_extract_string from __iter
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"emp_name\"")
                    // Join child side uses json_extract_string (resolved via fieldNameToRefMap)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.dept_id') = \"parent_0\".\"dept_id\"")
                    .contains("left outer join");
        }

        @Test
        void compile_iterableFieldAndJoin_producesUnnestAndJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "$.id"), expressionField("dept_name", "$.name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var nestedField = expressionField("item_type", "$.type");
            var iterableField = iterableField("item", "$.items[*]", Set.of(nestedField));

            var fields = new LinkedHashSet<Field>();
            fields.add(expressionField("emp_name", "$.name"));
            fields.add(iterableField);

            var view = createJsonViewWithFieldsAndJoins("employees.json", null, fields, Set.of(viewJoin), Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("left outer join")
                    .contains("json_extract_string(\"item\".\"unnest\", '$.type') \"item.item_type\"")
                    .contains("\"item\".\"__ord\" \"item.#\"")
                    .contains("\"parent_0\".\"dept_name\" \"department_name\"");
        }

        @Test
        void compile_joinConditionParentTemplateChildReference_producesConcatOnParentSide() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    referenceMap(ChildMap.class, "dept_id"),
                    templateMap(
                            ParentMap.class,
                            new CarmlTemplate.TextSegment("dept-"),
                            new CarmlTemplate.ExpressionSegment(0, "dept_id")));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("dept_id", "$.dept_id")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.dept_id')")
                    .contains("'dept-'")
                    .contains("\"parent_0\".\"dept_id\"")
                    .contains("||");
        }

        @Test
        void compile_joinConditionParentReferenceChildTemplate_producesConcatOnChildSide() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    templateMap(
                            ChildMap.class,
                            new CarmlTemplate.TextSegment("dept-"),
                            new CarmlTemplate.ExpressionSegment(0, "$.dept_id")),
                    referenceMap(ParentMap.class, "dept_id"));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("dept_id", "$.dept_id")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql)
                    .contains("'dept-'")
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.dept_id')")
                    .contains("\"parent_0\".\"dept_id\"")
                    .contains("||");
        }

        @Test
        void compile_joinConditionParentConstantChildReference_producesStringLiteralOnParentSide() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    referenceMap(ChildMap.class, "$.kind"), constantMap(ParentMap.class, "human"));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("kind", "$.kind")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.kind')")
                    .contains("'human'");
        }

        @Test
        void compile_joinConditionParentReferenceChildConstant_producesStringLiteralOnChildSide() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join =
                    joinConditionWithMaps(constantMap(ChildMap.class, "human"), referenceMap(ParentMap.class, "kind"));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("name", "$.name")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql).contains("'human'").contains("\"parent_0\".\"kind\"");
        }

        @Test
        void compile_joinConditionParentTemplateChildConstant_producesNonTrivialBothSides() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    constantMap(ChildMap.class, "fixed"),
                    templateMap(
                            ParentMap.class,
                            new CarmlTemplate.TextSegment("X-"),
                            new CarmlTemplate.ExpressionSegment(0, "dept_id")));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("name", "$.name")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql).contains("'fixed'").contains("'X-'").contains("\"parent_0\".\"dept_id\"");
        }

        @Test
        void compile_joinConditionParentConstantChildTemplate_producesNonTrivialBothSides() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    templateMap(
                            ChildMap.class,
                            new CarmlTemplate.TextSegment("X-"),
                            new CarmlTemplate.ExpressionSegment(0, "$.dept_id")),
                    constantMap(ParentMap.class, "fixed"));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("dept_id", "$.dept_id")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql)
                    .contains("'X-'")
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.dept_id')")
                    .contains("'fixed'");
        }

        @Test
        void compile_joinConditionConstantParentColumnSourceStrategy_producesStringLiteralOnParentSide() {
            // ColumnSourceStrategy is used for view-on-view sources; here we exercise it by
            // creating a CSV view (which uses ColumnSourceStrategy) and asserting the constant
            // parent side is emitted as a SQL string literal.
            var parentView = createCsvView(
                    "departments.csv", Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join =
                    joinConditionWithMaps(referenceMap(ChildMap.class, "kind"), constantMap(ParentMap.class, "human"));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createCsvViewWithJoins(
                    "employees.csv", Set.of(expressionField("kind", "kind")), Set.of(viewJoin), Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql).contains("\"view_source\".\"kind\"").contains("'human'");
        }

        @Test
        void compile_joinConditionParentTemplateChildTemplate_producesConcatOnBothSides() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var join = joinConditionWithMaps(
                    templateMap(
                            ChildMap.class,
                            new CarmlTemplate.TextSegment("dept-"),
                            new CarmlTemplate.ExpressionSegment(0, "$.dept_id")),
                    templateMap(
                            ParentMap.class,
                            new CarmlTemplate.TextSegment("dept-"),
                            new CarmlTemplate.ExpressionSegment(0, "dept_id")));
            var viewJoin = logicalViewJoin(parentView, Set.of(join), Set.of(joinField));

            var view = createJsonViewWithJoins(
                    "employees.json",
                    "$.employees[*]",
                    Set.of(expressionField("dept_id", "$.dept_id")),
                    Set.of(viewJoin),
                    Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            assertThat(sql)
                    .contains("'dept-'")
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.dept_id')")
                    .contains("\"parent_0\".\"dept_id\"")
                    .contains("||");
        }

        @Test
        void compile_joinProjectedFieldTemplate_producesConcatExpression() {
            // Mirrors RMLLVTC0010d: a leftJoin projects a parent field whose value is
            // a template referencing two parent fieldNames (json_first_name, json_last_name).
            var parentView = createJsonView(
                    "people.json",
                    "$.people[*]",
                    Set.of(
                            expressionField("json_first_name", "$.firstName"),
                            expressionField("json_last_name", "$.lastName")));

            var joinField = templateExpressionField(
                    "json_full_name",
                    new CarmlTemplate.ExpressionSegment(0, "json_first_name"),
                    new CarmlTemplate.TextSegment(" "),
                    new CarmlTemplate.ExpressionSegment(1, "json_last_name"));

            var joinCond = joinCondition("csv_name", "json_first_name");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var view = createCsvViewWithJoins(
                    "people.csv", Set.of(expressionField("csv_name", "name")), Set.of(viewJoin), Set.of());

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            // Template variables resolve to parent-alias-qualified columns of the compiled parent
            // subquery. The parent view exposes each fieldName as a column.
            assertThat(sql)
                    .contains("\"parent_0\".\"json_first_name\"")
                    .contains("\"parent_0\".\"json_last_name\"")
                    // Literal segment between the two variables.
                    .contains("' '")
                    // DuckDB uses || for string concatenation.
                    .contains("||")
                    // The whole concatenation is aliased to the projection field name.
                    .contains("\"json_full_name\"")
                    // No reference-style ordinal/type companion columns are emitted for template projections.
                    .doesNotContain("\"json_full_name.#\"")
                    .doesNotContain("\"json_full_name.__type\"");
        }

        @Test
        void compile_joinProjectedFieldConstant_producesInlineLiteral() {
            // Mirrors RMLLVTC0010e: an innerJoin projects a constant-valued field "status".
            var parentView =
                    createJsonView("people.json", "$.people[*]", Set.of(expressionField("json_name", "$.name")));

            var joinField = constantExpressionField("status", "student");
            var joinCond = joinCondition("csv_name", "json_name");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var view = createCsvViewWithJoins(
                    "people.csv", Set.of(expressionField("csv_name", "name")), Set.of(), Set.of(viewJoin));

            var sql = DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();

            // The constant becomes a SQL string literal aliased to the projection field name.
            assertThat(sql)
                    .contains("'student'")
                    .contains("\"status\"")
                    // INNER JOIN, not LEFT.
                    .doesNotContain("left outer join")
                    // No reference-style ordinal/type companion columns are emitted for constant projections.
                    .doesNotContain("\"status.#\"")
                    .doesNotContain("\"status.__type\"");
        }
    }

    // --- Mixed-formulation iterable field tests ---

    @Nested
    class MixedFormulationIterable {

        @Test
        void compile_csvParentWithJsonArrayChild_producesJsonExtractUnnest() {
            // CSV source with a column "items" containing JSON array text.
            // The IterableField child uses JSONPath formulation with array iterator $[*].
            var nestedType = expressionField("type", "$.type");
            var nestedWeight = expressionField("weight", "$.weight");
            var jsonIterable =
                    mixedFormulationIterableField("item", "$[*]", Rdf.Ql.JsonPath, Set.of(nestedType, nestedWeight));

            var parentField = expressionFieldWithChildren("items", "items", Set.of(jsonIterable));
            var idField = expressionField("id", "id");

            var fields = new LinkedHashSet<Field>();
            fields.add(idField);
            fields.add(parentField);

            var view = createCsvViewWithMixedFields("data.csv", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // CSV source read
            assertThat(sql)
                    .contains("read_csv('data.csv'")
                    .contains("all_varchar = true")
                    // Parent CSV column projected
                    .contains("\"items\" \"items\"")
                    // JSON array extraction and unnest from parent column
                    .contains("json_extract(\"view_source\".\"items\"")
                    .contains("$[*]")
                    // Ordinal generation via range(len(...))
                    .contains("unnest(range(len(")
                    // Nested field extraction using json_extract_string from unnested JSON
                    .contains("json_extract_string(")
                    .contains("'$.type'")
                    .contains("\"items.item.type\"")
                    .contains("'$.weight'")
                    .contains("\"items.item.weight\"")
                    // Type companion columns via json_type
                    .contains("json_type(")
                    .contains("\"items.item.type.__type\"")
                    .contains("\"items.item.weight.__type\"")
                    // Ordinal column
                    .contains("\"items.item.#\"");
        }

        @Test
        void compile_csvParentWithJsonSingleValueChild_producesListValueWrapping() {
            // CSV source with a column "metadata" containing a single JSON object.
            // The IterableField child uses JSONPath formulation with single-value iterator $.
            var nestedName = expressionField("name", "$.name");
            var jsonIterable = mixedFormulationIterableField("entry", "$", Rdf.Ql.JsonPath, Set.of(nestedName));

            var parentField = expressionFieldWithChildren("metadata", "metadata", Set.of(jsonIterable));

            var fields = new LinkedHashSet<Field>();
            fields.add(parentField);

            var view = createCsvViewWithMixedFields("data.csv", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Single-value iterator wraps in list_value for a single-row unnest
            assertThat(sql)
                    .contains("list_value(json_extract(")
                    .contains("\"view_source\".\"metadata\"")
                    // Nested field extraction
                    .contains("json_extract_string(")
                    .contains("'$.name'")
                    .contains("\"metadata.entry.name\"");
        }

        @Test
        void compile_jsonParentWithCsvChild_producesStringSplitUnnest() {
            // JSON source with iterator, containing a field "csv_data" with embedded CSV text.
            // The IterableField child uses CSV formulation.
            var nestedCity = expressionField("city", "city");
            var nestedPop = expressionField("population", "population");
            var csvIterable = mixedFormulationIterableField("row", null, Rdf.Ql.Csv, Set.of(nestedCity, nestedPop));

            var parentField = expressionFieldWithChildren("csv_data", "$.csv_data", Set.of(csvIterable));
            var nameField = expressionField("name", "$.name");

            var fields = new LinkedHashSet<Field>();
            fields.add(nameField);
            fields.add(parentField);

            var view = createJsonViewWithFields("data.json", "$.records[*]", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // JSON source with iterator
            assertThat(sql)
                    .contains("read_text('data.json')")
                    .contains("json_extract(content, '$.records[*]')")
                    // Top-level JSON field
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.name') \"name\"")
                    // CSV row splitting: string_split by newline, skip header with [2:]
                    .contains("string_split(")
                    .contains("chr(10)")
                    .contains("[2:]")
                    // Column position lookup via list_position
                    .contains("list_position(")
                    // Field extraction via list_extract
                    .contains("list_extract(")
                    .contains("\"csv_data.row.city\"")
                    .contains("\"csv_data.row.population\"")
                    // Ordinal column
                    .contains("\"csv_data.row.#\"")
                    // CSV type companions are null (all strings)
                    .contains("\"csv_data.row.city.__type\"")
                    .contains("\"csv_data.row.population.__type\"");
        }

        @Test
        void compile_csvParentWithJsonChildAndProjection_selectsOnlyProjectedNestedFields() {
            // CSV source with a column "items" containing JSON array text.
            // Only "items.item.type" is projected, so "items.item.weight" should be excluded.
            var nestedType = expressionField("type", "$.type");
            var nestedWeight = expressionField("weight", "$.weight");
            var jsonIterable =
                    mixedFormulationIterableField("item", "$[*]", Rdf.Ql.JsonPath, Set.of(nestedType, nestedWeight));

            var parentField = expressionFieldWithChildren("items", "items", Set.of(jsonIterable));

            var fields = new LinkedHashSet<Field>();
            fields.add(parentField);

            var view = createCsvViewWithMixedFields("data.csv", fields);
            var context = EvaluationContext.withProjectedFields(Set.of("items.item.type"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Projected field IS present
            assertThat(sql)
                    .contains("\"items.item.type\"")
                    // Non-projected field is NOT present
                    .doesNotContain("\"items.item.weight\"")
                    // Parent expression field is still included (needed for mixed-formulation child)
                    .contains("\"items\"")
                    // Ordinal column is present
                    .contains("\"items.item.#\"");
        }
    }

    // --- Source table resolver tests ---

    @Nested
    class SourceTableResolver {

        @Test
        void compile_withResolver_substitutesTableNameInSql() {
            var view = createJsonView("file.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            // The resolver returns a fully qualified table reference (as produced by
            // DuckDbSourceTableCache.qualify()), which the compiler uses as-is.
            var compiledView =
                    DuckDbViewCompiler.compile(view, context, sourceSql -> "\"memory\".\"main\".\"__carml_src_0\"");

            assertThat(compiledView.sql()).contains("\"__carml_src_0\"");
            assertThat(compiledView.sql()).doesNotContain("read_");
        }

        @Test
        void compile_withResolver_returningNull_usesRawSourceSql() {
            var view = createJsonView("file.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var compiledView = DuckDbViewCompiler.compile(view, context, sourceSql -> null);

            assertThat(compiledView.sql()).doesNotContain("__carml_src");
            assertThat(compiledView.sql()).doesNotContain("\"null\"");
        }

        @Test
        void compile_withNullResolver_producesSameSqlAsTwoArgCompile() {
            var view = createJsonView("file.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.defaults();

            var withNull = DuckDbViewCompiler.compile(view, context, null);
            var without = DuckDbViewCompiler.compile(view, context);

            assertThat(withNull.sql()).isEqualTo(without.sql());
        }

        @Test
        void compile_withResolver_exceptionInCompile_cleansUpThreadLocal() {
            var view = mock(LogicalView.class);
            lenient().when(view.getViewOn()).thenReturn(mock(AbstractLogicalSource.class));
            lenient().when(view.getFields()).thenReturn(Set.of());
            lenient().when(view.getLeftJoins()).thenReturn(Set.of());
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());
            lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());
            lenient().when(view.getResourceName()).thenReturn("failView");

            UnaryOperator<String> resolver = sql -> "__carml_src_0";
            var context = EvaluationContext.defaults();
            assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view, context, resolver));

            // After the exception the ThreadLocal must be clean — a subsequent compile
            // must not see a stale resolver.
            var goodView = createJsonView("good.json", null, Set.of(expressionField("id", "id")));
            var sql = DuckDbViewCompiler.compile(goodView, EvaluationContext.defaults())
                    .sql();
            assertThat(sql).doesNotContain("__carml_src");
        }
    }

    // --- Helper methods ---

    /**
     * Creates a {@link LogicalSource} mock with a lenient stub on
     * {@link LogicalSource#resolveIteratorAsString()} that mirrors the production default-method
     * semantics. Mockito does not execute default interface methods on mocks, so the stub
     * reproduces the lookup chain: declared iterator first, then the formulation's default
     * (derived from its IRI for {@code rml:JSONPath} → {@code "$"} and {@code rml:XPath} →
     * {@code "/"} since mock formulations don't execute their own default methods either).
     * Tests can override either layer with explicit stubs.
     */
    private static LogicalSource newLogicalSourceMock() {
        var logicalSource = mock(LogicalSource.class);
        lenient().when(logicalSource.resolveIteratorAsString()).thenAnswer(invocation -> {
            var declared = logicalSource.getIterator();
            if (declared != null && !declared.isBlank()) {
                return Optional.of(declared);
            }
            var formulation = logicalSource.getReferenceFormulation();
            if (formulation == null) {
                return Optional.empty();
            }
            var iri = formulation.getAsResource();
            if (Rdf.Rml.JsonPath.equals(iri) || Rdf.Ql.JsonPath.equals(iri)) {
                return Optional.of("$");
            }
            if (Rdf.Rml.XPath.equals(iri) || Rdf.Ql.XPath.equals(iri)) {
                return Optional.of("/");
            }
            return Optional.empty();
        });
        return logicalSource;
    }

    private static ExpressionField expressionField(String fieldName, String reference) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(reference);
        return field;
    }

    private static ExpressionField templateExpressionField(String fieldName, CarmlTemplate.Segment... segments) {
        var template = mock(Template.class);
        lenient().when(template.getSegments()).thenReturn(List.of(segments));

        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(null);
        lenient().when(field.getTemplate()).thenReturn(template);
        return field;
    }

    private static ExpressionField constantExpressionField(String fieldName, String constantValue) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(null);
        lenient()
                .when(field.getConstant())
                .thenReturn(SimpleValueFactory.getInstance().createLiteral(constantValue));
        return field;
    }

    /**
     * Creates an ExpressionField mock that has child fields, used for mixed-formulation scenarios
     * where a parent expression field contains embedded data in a different format.
     */
    @SuppressWarnings("unchecked")
    private static ExpressionField expressionFieldWithChildren(
            String fieldName, String reference, Set<? extends Field> children) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(reference);
        lenient().when(field.getFields()).thenReturn((Set<Field>) children);
        return field;
    }

    @SuppressWarnings("unchecked")
    private static IterableField iterableField(String fieldName, String iterator, Set<ExpressionField> nestedFields) {
        var field = mock(IterableField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getIterator()).thenReturn(iterator);
        lenient().when(field.getFields()).thenReturn((Set<Field>) (Set<?>) nestedFields);
        return field;
    }

    /**
     * Creates an IterableField mock with a reference formulation, used for mixed-formulation
     * scenarios where a child iterable uses a different formulation than its parent source.
     */
    @SuppressWarnings("unchecked")
    private static IterableField mixedFormulationIterableField(
            String fieldName,
            String iterator,
            org.eclipse.rdf4j.model.Resource formulationIri,
            Set<ExpressionField> nestedFields) {
        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(formulationIri);

        var field = mock(IterableField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getIterator()).thenReturn(iterator);
        lenient().when(field.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(field.getFields()).thenReturn((Set<Field>) (Set<?>) nestedFields);
        return field;
    }

    private static Join joinCondition(String childRef, String parentRef) {
        var childMap = mock(ChildMap.class);
        lenient().when(childMap.getReference()).thenReturn(childRef);

        var parentMap = mock(ParentMap.class);
        lenient().when(parentMap.getReference()).thenReturn(parentRef);

        var join = mock(Join.class);
        lenient().when(join.getChildMap()).thenReturn(childMap);
        lenient().when(join.getParentMap()).thenReturn(parentMap);

        return join;
    }

    private static Join joinConditionWithMaps(ChildMap childMap, ParentMap parentMap) {
        var join = mock(Join.class);
        lenient().when(join.getChildMap()).thenReturn(childMap);
        lenient().when(join.getParentMap()).thenReturn(parentMap);
        return join;
    }

    private static <T extends io.carml.model.ExpressionMap> T referenceMap(Class<T> type, String reference) {
        var map = mock(type);
        lenient().when(map.getReference()).thenReturn(reference);
        return map;
    }

    private static <T extends io.carml.model.ExpressionMap> T templateMap(
            Class<T> type, CarmlTemplate.Segment... segments) {
        var template = mock(Template.class);
        lenient().when(template.getSegments()).thenReturn(List.of(segments));

        var map = mock(type);
        lenient().when(map.getTemplate()).thenReturn(template);
        return map;
    }

    private static <T extends io.carml.model.ExpressionMap> T constantMap(Class<T> type, String value) {
        var map = mock(type);
        lenient()
                .when(map.getConstant())
                .thenReturn(SimpleValueFactory.getInstance().createLiteral(value));
        return map;
    }

    private static LogicalViewJoin logicalViewJoin(
            LogicalView parentView, Set<Join> joinConditions, Set<ExpressionField> fields) {
        var viewJoin = mock(LogicalViewJoin.class);
        lenient().when(viewJoin.getParentLogicalView()).thenReturn(parentView);
        lenient().when(viewJoin.getJoinConditions()).thenReturn(joinConditions);
        lenient().when(viewJoin.getFields()).thenReturn(fields);
        return viewJoin;
    }

    private static LogicalView createJsonView(String fileName, String iterator, Set<ExpressionField> fields) {
        return createViewWithRefFormulationAndIterator(Rdf.Ql.JsonPath, fileName, iterator, fields);
    }

    private static LogicalView createJsonViewWithFields(String fileName, String iterator, Set<Field> fields) {
        return createViewWithRefFormulationAndIteratorMixed(Rdf.Ql.JsonPath, fileName, iterator, fields);
    }

    private static LogicalView createJsonViewWithJoins(
            String fileName,
            String iterator,
            Set<ExpressionField> fields,
            Set<LogicalViewJoin> leftJoins,
            Set<LogicalViewJoin> innerJoins) {
        var view = createViewWithRefFormulationAndIterator(Rdf.Ql.JsonPath, fileName, iterator, fields);
        lenient().when(view.getLeftJoins()).thenReturn(leftJoins);
        lenient().when(view.getInnerJoins()).thenReturn(innerJoins);
        return view;
    }

    private static LogicalView createJsonViewWithFieldsAndJoins(
            String fileName,
            String iterator,
            Set<Field> fields,
            Set<LogicalViewJoin> leftJoins,
            Set<LogicalViewJoin> innerJoins) {
        var view = createViewWithRefFormulationAndIteratorMixed(Rdf.Ql.JsonPath, fileName, iterator, fields);
        lenient().when(view.getLeftJoins()).thenReturn(leftJoins);
        lenient().when(view.getInnerJoins()).thenReturn(innerJoins);
        return view;
    }

    private static LogicalView createCsvView(String fileName, Set<ExpressionField> fields) {
        return createViewWithRefFormulationAndIterator(Rdf.Ql.Csv, fileName, null, fields);
    }

    private static LogicalView createCsvViewWithMixedFields(String fileName, Set<Field> fields) {
        return createViewWithRefFormulationAndIteratorMixed(Rdf.Ql.Csv, fileName, null, fields);
    }

    private static LogicalView createCsvViewWithJoins(
            String fileName,
            Set<ExpressionField> fields,
            Set<LogicalViewJoin> leftJoins,
            Set<LogicalViewJoin> innerJoins) {
        var view = createViewWithRefFormulationAndIterator(Rdf.Ql.Csv, fileName, null, fields);
        lenient().when(view.getLeftJoins()).thenReturn(leftJoins);
        lenient().when(view.getInnerJoins()).thenReturn(innerJoins);
        return view;
    }

    private static LogicalView createViewWithRefFormulation(
            org.eclipse.rdf4j.model.Resource refIri, String fileName, Set<ExpressionField> fields) {
        return createViewWithRefFormulationAndIterator(refIri, fileName, null, fields);
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createViewWithRefFormulationAndIterator(
            org.eclipse.rdf4j.model.Resource refIri, String fileName, String iterator, Set<ExpressionField> fields) {
        var fileSource = mock(FileSource.class);
        lenient().when(fileSource.getUrl()).thenReturn(fileName);

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(refIri);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(fileSource);
        lenient().when(logicalSource.getIterator()).thenReturn(iterator);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        var fieldSet = (Set<Field>) (Set<?>) fields;
        lenient().when(view.getFields()).thenReturn(fieldSet);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createViewWithRefFormulationAndIteratorMixed(
            Resource refIri, String fileName, String iterator, Set<Field> fields) {
        var fileSource = mock(FileSource.class);
        lenient().when(fileSource.getUrl()).thenReturn(fileName);

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(refIri);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(fileSource);
        lenient().when(logicalSource.getIterator()).thenReturn(iterator);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn(fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createSqlViewWithQuery(String query, Set<ExpressionField> fields) {
        var refFormulation = mock(ReferenceFormulation.class);
        when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Rdb);

        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        when(logicalSource.getQuery()).thenReturn(query);

        var view = mock(LogicalView.class);
        when(view.getViewOn()).thenReturn(logicalSource);
        when(view.getFields()).thenReturn(castFieldSet(fields));
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createSqlViewWithTable(String tableName, Set<ExpressionField> fields) {
        var refFormulation = mock(ReferenceFormulation.class);
        when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Rdb);

        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getQuery()).thenReturn(null);
        when(logicalSource.getTableName()).thenReturn(tableName);

        var view = mock(LogicalView.class);
        when(view.getViewOn()).thenReturn(logicalSource);
        when(view.getFields()).thenReturn(castFieldSet(fields));
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createSqlViewWithDatabaseSource(DatabaseSource dbSource, Set<ExpressionField> fields) {
        var refFormulation = mock(ReferenceFormulation.class);
        when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Rdb);

        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        when(logicalSource.getQuery()).thenReturn(null);
        when(logicalSource.getTableName()).thenReturn(null);
        when(logicalSource.getSource()).thenReturn(dbSource);

        var view = mock(LogicalView.class);
        when(view.getViewOn()).thenReturn(logicalSource);
        when(view.getFields()).thenReturn(castFieldSet(fields));
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createSqlViewWithQueryAndFormulation(
            org.eclipse.rdf4j.model.Resource refIri, String query, String tableName, Set<ExpressionField> fields) {
        var refFormulation = mock(ReferenceFormulation.class);
        when(refFormulation.getAsResource()).thenReturn(refIri);

        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getQuery()).thenReturn(query);
        lenient().when(logicalSource.getTableName()).thenReturn(tableName);

        var view = mock(LogicalView.class);
        when(view.getViewOn()).thenReturn(logicalSource);
        when(view.getFields()).thenReturn(castFieldSet(fields));
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    @SuppressWarnings("unchecked")
    private static Set<Field> castFieldSet(Set<ExpressionField> fields) {
        return (Set<Field>) (Set<?>) fields;
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createViewOnView(LogicalView innerView, Set<ExpressionField> fields) {
        var outerView = mock(LogicalView.class);
        lenient().when(outerView.getViewOn()).thenReturn(innerView);
        var fieldSet = (Set<Field>) (Set<?>) fields;
        lenient().when(outerView.getFields()).thenReturn(fieldSet);
        lenient().when(outerView.getResourceName()).thenReturn("outerView");
        lenient().when(outerView.getStructuralAnnotations()).thenReturn(Set.of());
        return outerView;
    }

    // --- Annotation mock helpers ---

    private static PrimaryKeyAnnotation primaryKeyAnnotation(ExpressionField... fields) {
        var annotation = mock(PrimaryKeyAnnotation.class);
        lenient().when(annotation.getOnFields()).thenReturn(List.of(fields));
        return annotation;
    }

    private static UniqueAnnotation uniqueAnnotation(ExpressionField... fields) {
        var annotation = mock(UniqueAnnotation.class);
        lenient().when(annotation.getOnFields()).thenReturn(List.of(fields));
        return annotation;
    }

    private static NotNullAnnotation notNullAnnotation(ExpressionField... fields) {
        var annotation = mock(NotNullAnnotation.class);
        lenient().when(annotation.getOnFields()).thenReturn(List.of(fields));
        return annotation;
    }

    private static ForeignKeyAnnotation foreignKeyAnnotation(
            LogicalView targetView, List<ExpressionField> onFields, List<ExpressionField> targetFields) {
        var annotation = mock(ForeignKeyAnnotation.class);
        lenient().when(annotation.getOnFields()).thenReturn(List.copyOf(onFields));
        lenient().when(annotation.getTargetView()).thenReturn(targetView);
        lenient().when(annotation.getTargetFields()).thenReturn(List.copyOf(targetFields));
        return annotation;
    }

    private static InclusionAnnotation inclusionAnnotation(
            LogicalView targetView, List<ExpressionField> onFields, List<ExpressionField> targetFields) {
        var annotation = mock(InclusionAnnotation.class);
        lenient().when(annotation.getOnFields()).thenReturn(List.copyOf(onFields));
        lenient().when(annotation.getTargetView()).thenReturn(targetView);
        lenient().when(annotation.getTargetFields()).thenReturn(List.copyOf(targetFields));
        return annotation;
    }

    private static LogicalView createJsonViewWithAnnotations(
            String fileName, String iterator, Set<ExpressionField> fields, Set<StructuralAnnotation> annotations) {
        var view = createViewWithRefFormulationAndIterator(Rdf.Ql.JsonPath, fileName, iterator, fields);
        lenient().when(view.getStructuralAnnotations()).thenReturn(annotations);
        return view;
    }

    private static LogicalView createJsonViewWithJoinsAndAnnotations(
            String fileName,
            String iterator,
            Set<ExpressionField> fields,
            Set<LogicalViewJoin> leftJoins,
            Set<LogicalViewJoin> innerJoins,
            Set<StructuralAnnotation> annotations) {
        var view = createViewWithRefFormulationAndIterator(Rdf.Ql.JsonPath, fileName, iterator, fields);
        lenient().when(view.getLeftJoins()).thenReturn(leftJoins);
        lenient().when(view.getInnerJoins()).thenReturn(innerJoins);
        lenient().when(view.getStructuralAnnotations()).thenReturn(annotations);
        return view;
    }

    // --- View-on-view composition tests ---

    @Nested
    class ViewOnViewCompilation {

        @Test
        void compile_viewOnView_compilesInnerViewAsSubquery() {
            // Inner view: JSON source with field "name" referencing "$.name"
            var innerView = createJsonView("people.json", "$.people[*]", Set.of(expressionField("name", "$.name")));

            // Outer view: references inner view's "name" column and renames it to "newName"
            var outerView = createViewOnView(innerView, Set.of(expressionField("newName", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(outerView, context).sql();

            // The inner view's CTE query must be parenthesized as a derived table
            assertThat(sql)
                    .contains("(with ")
                    // The inner view's SQL should appear as a subquery within the outer query
                    .contains("read_text('people.json')")
                    .contains("json_extract(content, '$.people[*]')")
                    // The outer view should reference "name" as a column (via ColumnSourceStrategy)
                    .contains("\"view_source\".\"name\" \"newName\"");
        }

        @Test
        void compile_viewOnView_usesColumnStrategyForOuterFields() {
            // Inner view: JSON source with field "age" from JSON (default-iterator path).
            var innerView = createJsonView("data.json", null, Set.of(expressionField("age", "age")));

            // Outer view: references inner view's "age" column.
            var outerView = createViewOnView(innerView, Set.of(expressionField("person_age", "age")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(outerView, context).sql();

            // The outer view uses ColumnSourceStrategy: direct column reference, no
            // json_extract_string at the outer level. The inner CTE still uses the iterator
            // path's json_extract_string to extract the "age" column from JSON.
            assertThat(sql)
                    .contains("\"view_source\".\"age\" \"person_age\"")
                    // Inner json_extract_string is for the inner view's CTE, not the outer projection
                    .contains("json_extract_string(\"view_source\".\"__iter\", 'age') \"age\"");
        }

        @Test
        void compile_viewOnViewCycle_throwsIllegalArgument() {
            // Create expression fields before mocks to avoid UnfinishedStubbingException
            var f1 = expressionField("f1", "f2");
            var f2 = expressionField("f2", "f1");
            var fields1 = castFieldSet(Set.of(f1));
            var fields2 = castFieldSet(Set.of(f2));

            // Create two views that reference each other
            var view1 = mock(LogicalView.class);
            var view2 = mock(LogicalView.class);

            lenient().when(view1.getViewOn()).thenReturn(view2);
            lenient().when(view1.getResourceName()).thenReturn("view1");
            lenient().when(view1.getFields()).thenReturn(fields1);
            lenient().when(view1.getStructuralAnnotations()).thenReturn(Set.of());

            lenient().when(view2.getViewOn()).thenReturn(view1);
            lenient().when(view2.getResourceName()).thenReturn("view2");
            lenient().when(view2.getFields()).thenReturn(fields2);
            lenient().when(view2.getStructuralAnnotations()).thenReturn(Set.of());

            var context = EvaluationContext.defaults();

            var ex = assertThrows(IllegalArgumentException.class, () -> DuckDbViewCompiler.compile(view1, context));
            assertThat(ex.getMessage()).contains("Cycle detected");
        }

        @Test
        void compile_viewOnView_projectsTypeCompanionFromInnerView() {
            var innerView = createJsonView("people.json", "$.people[*]", Set.of(expressionField("name", "$.name")));
            var outerView = createViewOnView(innerView, Set.of(expressionField("person_name", "name")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(outerView, context).sql();

            // Outer ColumnSourceStrategy with hasTypeCompanions=true projects the inner type column
            assertThat(sql).contains("\"view_source\".\"name.__type\" \"person_name.__type\"");
        }

        @Test
        void compile_threeLevelViewOnViewOnView_compilesCorrectly() {
            var innermost = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var middle = createViewOnView(innermost, Set.of(expressionField("mid_id", "id")));
            var outer = createViewOnView(middle, Set.of(expressionField("out_id", "mid_id")));

            var sql = DuckDbViewCompiler.compile(outer, EvaluationContext.defaults())
                    .sql();

            // Two levels of subquery nesting on top of the default-iterator JSON path.
            assertThat(sql)
                    .contains("read_text('data.json')")
                    .contains("json_extract(content, '$')")
                    .contains("\"view_source\".\"mid_id\" \"out_id\"");
        }
    }

    // --- Structural annotation optimization tests ---

    @Nested
    class AnnotationOptimizations {

        @Test
        void compile_primaryKeyCoveringAllFields_omitsDistinct() {
            var idField = expressionField("id", "id");
            var nameField = expressionField("name", "name");

            var pkAnnotation = primaryKeyAnnotation(idField, nameField);
            var view =
                    createJsonViewWithAnnotations("data.json", null, Set.of(idField, nameField), Set.of(pkAnnotation));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // PK covers all selected fields, so DISTINCT should be omitted
            assertThat(sql).doesNotContain("select distinct").doesNotContain("\"deduped\"");
        }

        @Test
        void compile_uniquePlusNotNullCoveringAllFields_omitsDistinct() {
            var idField = expressionField("id", "id");
            var nameField = expressionField("name", "name");

            var uniqueAnnotation = uniqueAnnotation(idField);
            var notNullAnnotation = notNullAnnotation(idField);
            var view = createJsonViewWithAnnotations(
                    "data.json", null, Set.of(idField, nameField), Set.of(uniqueAnnotation, notNullAnnotation));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Unique + NotNull covers all selected fields (unique field "id" is in selected fields
            // and is NotNull), so DISTINCT should be omitted
            assertThat(sql).doesNotContain("select distinct").doesNotContain("\"deduped\"");
        }

        @Test
        void compile_uniqueWithoutNotNull_retainsDistinct() {
            var idField = expressionField("id", "id");
            var nameField = expressionField("name", "name");

            // Unique on "id" but no NotNull — cannot skip DISTINCT
            var uniqueAnnotation = uniqueAnnotation(idField);
            var view = createJsonViewWithAnnotations(
                    "data.json", null, Set.of(idField, nameField), Set.of(uniqueAnnotation));
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Without NotNull, Unique alone is insufficient — DISTINCT must remain
            assertThat(sql).contains("select distinct").contains("\"deduped\"");
        }

        @Test
        void compile_foreignKeyNotProjected_removesJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            // FK annotation from child field "dept_id" to the parent view
            var childFkField = expressionField("dept_id", "dept_id");
            var parentFkField = expressionField("dept_id", "id");
            var fkAnnotation = foreignKeyAnnotation(parentView, List.of(childFkField), List.of(parentFkField));

            // Only project "emp_name" — the join's "department_name" is NOT projected
            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of(fkAnnotation));
            var context = EvaluationContext.withProjectedFields(Set.of("emp_name"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // FK guarantees referential integrity and parent fields are not needed
            assertThat(sql)
                    .doesNotContain("left outer join")
                    .doesNotContain("join (")
                    .doesNotContain("\"parent_0\"");
        }

        @Test
        void compile_foreignKeyWithProjectedParentFields_retainsJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var childFkField = expressionField("dept_id", "dept_id");
            var parentFkField = expressionField("dept_id", "id");
            var fkAnnotation = foreignKeyAnnotation(parentView, List.of(childFkField), List.of(parentFkField));

            // Project both "emp_name" AND "department_name" — parent field IS projected
            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of(fkAnnotation));
            var context = EvaluationContext.withProjectedFields(Set.of("emp_name", "department_name"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Parent fields are projected — join must be retained
            assertThat(sql).contains("left outer join").contains("\"parent_0\"");
        }

        @Test
        void compile_foreignKeyOnOtherParentField_keepsUnusedLeftJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileUnusedDeptJoin(
                    false,
                    parentView -> Set.of(foreignKeyAnnotation(
                            parentView, List.of(deptIdField), List.of(expressionField("dept_name", "name")))));

            // The key says nothing about how many parents match the join, so the join stays
            assertThat(sql).contains("\"parent_0\"");
        }

        @Test
        void compile_inclusionOnJoinFields_keepsUnusedLeftJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileUnusedDeptJoin(
                    false,
                    parentView -> Set.of(inclusionAnnotation(
                            parentView, List.of(deptIdField), List.of(expressionField("dept_id", "id")))));

            assertThat(sql).contains("\"parent_0\"");
        }

        @Test
        void compile_foreignKeyWithoutNotNull_keepsUnusedInnerJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileUnusedDeptJoin(
                    true,
                    parentView -> Set.of(foreignKeyAnnotation(
                            parentView, List.of(deptIdField), List.of(expressionField("dept_id", "id")))));

            // The inner join drops rows with a null key, so it cannot be removed
            assertThat(sql).contains("\"parent_0\"");
        }

        @Test
        void compile_notNullAndForeignKeyOnJoinFields_removesUnusedInnerJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileUnusedDeptJoin(
                    true,
                    parentView -> Set.of(
                            notNullAnnotation(deptIdField),
                            foreignKeyAnnotation(
                                    parentView, List.of(deptIdField), List.of(expressionField("dept_id", "id")))));

            assertThat(sql).doesNotContain("\"parent_0\"");
        }

        @Test
        void compile_foreignKeyTargetFieldWithoutName_keepsJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");
            var unnamedField = mock(ExpressionField.class);

            var sql = compileUnusedDeptJoin(
                    true,
                    parentView -> Set.of(
                            notNullAnnotation(deptIdField),
                            foreignKeyAnnotation(parentView, List.of(deptIdField), List.of(unnamedField))));

            // A field resource without rml:fieldName covers no join, and must not fail compilation
            assertThat(sql).contains("\"parent_0\"");
        }

        /** Joins departments on dept_id. The context projects only emp_name, so it uses no join field. */
        private String compileUnusedDeptJoin(
                boolean innerJoin, Function<LogicalView, Set<StructuralAnnotation>> annotations) {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition("dept_id", "dept_id")), Set.of(joinField));

            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name"), expressionField("dept_id", "dept_id")),
                    innerJoin ? Set.of() : Set.of(viewJoin),
                    innerJoin ? Set.of(viewJoin) : Set.of(),
                    annotations.apply(parentView));

            return DuckDbViewCompiler.compile(view, EvaluationContext.withProjectedFields(Set.of("emp_name")))
                    .sql();
        }

        @Test
        void compile_notNullOnChildJoinKeysOnly_keepsLeftJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileDeptJoin(parentView -> Set.of(notNullAnnotation(deptIdField)));

            // A non-null key can still have no parent match, so the join must stay LEFT
            assertThat(sql).contains("left outer join");
        }

        @Test
        void compile_notNullAndForeignKeyOnChildJoinKeys_upgradesLeftToInner() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileDeptJoin(parentView -> Set.of(
                    notNullAnnotation(deptIdField),
                    foreignKeyAnnotation(parentView, List.of(deptIdField), List.of(expressionField("dept_id", "id")))));

            assertThat(sql).doesNotContain("left outer join").contains("join (").contains("\"parent_0\"");
        }

        @Test
        void compile_notNullAndInclusionOnChildJoinKeys_upgradesLeftToInner() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileDeptJoin(parentView -> Set.of(
                    notNullAnnotation(deptIdField),
                    inclusionAnnotation(parentView, List.of(deptIdField), List.of(expressionField("dept_id", "id")))));

            assertThat(sql).doesNotContain("left outer join").contains("join (");
        }

        @Test
        void compile_notNullAndForeignKeyOnOtherParentField_keepsLeftJoin() {
            var deptIdField = expressionField("dept_id", "dept_id");

            var sql = compileDeptJoin(parentView -> Set.of(
                    notNullAnnotation(deptIdField),
                    foreignKeyAnnotation(
                            parentView, List.of(deptIdField), List.of(expressionField("dept_name", "name")))));

            assertThat(sql).contains("left outer join");
        }

        private String compileDeptJoin(Function<LogicalView, Set<StructuralAnnotation>> annotations) {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name"), expressionField("dept_id", "dept_id")),
                    Set.of(viewJoin),
                    Set.of(),
                    annotations.apply(parentView));

            return DuckDbViewCompiler.compile(view, EvaluationContext.defaults())
                    .sql();
        }

        @Test
        void compile_noNotNullOnChildJoinKeys_keepsLeftJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            // No NotNull annotations at all
            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of());
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Without NotNull, LEFT JOIN stays as LEFT JOIN
            assertThat(sql).contains("left outer join");
        }

        @Test
        void compile_primaryKeyNotInProjection_retainsDistinct() {
            var idField = expressionField("id", "id");
            var nameField = expressionField("name", "name");

            // PK on {id, name}, but only "name" is projected — PK not fully covered
            var pkAnnotation = primaryKeyAnnotation(idField, nameField);
            var view =
                    createJsonViewWithAnnotations("data.json", null, Set.of(idField, nameField), Set.of(pkAnnotation));
            var context = EvaluationContext.of(Set.of("name"), DedupStrategy.exact(), null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("select distinct");
        }

        @Test
        void compile_foreignKeyWithEmptyProjection_retainsJoin() {
            var parentView = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCond), Set.of(joinField));

            var childFkField = expressionField("dept_id", "dept_id");
            var parentFkField = expressionField("dept_id", "id");
            var fkAnnotation = foreignKeyAnnotation(parentView, List.of(childFkField), List.of(parentFkField));

            // Empty projection = "all fields" — parent fields ARE implicitly projected
            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of(fkAnnotation));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("left outer join").contains("\"parent_0\"");
        }

        @Test
        void compile_foreignKeyTargetingDifferentParent_retainsJoin() {
            var actualParent = createJsonView(
                    "departments.json",
                    null,
                    Set.of(expressionField("dept_id", "id"), expressionField("dept_name", "name")));
            var differentParent = createJsonView("offices.json", null, Set.of(expressionField("office_id", "id")));

            var joinField = expressionField("department_name", "dept_name");
            var joinCond = joinCondition("dept_id", "dept_id");
            var viewJoin = logicalViewJoin(actualParent, Set.of(joinCond), Set.of(joinField));

            // FK points to differentParent, NOT actualParent
            var childFkField = expressionField("office_id", "office_id");
            var parentFkField = expressionField("office_id", "id");
            var fkAnnotation = foreignKeyAnnotation(differentParent, List.of(childFkField), List.of(parentFkField));

            var view = createJsonViewWithJoinsAndAnnotations(
                    "employees.json",
                    null,
                    Set.of(expressionField("emp_name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of(fkAnnotation));
            var context = EvaluationContext.withProjectedFields(Set.of("emp_name"));

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // FK does not match this join's parent — join must be retained
            assertThat(sql).contains("left outer join").contains("\"parent_0\"");
        }

        @Test
        void compile_notNullOnPartialChildJoinKeys_keepsLeftJoin() {
            var parentView = createJsonView(
                    "details.json", null, Set.of(expressionField("id", "id"), expressionField("region", "region")));

            var joinField = expressionField("detail_region", "region");
            var cond1 = joinCondition("id", "id");
            var cond2 = joinCondition("region", "region");
            var viewJoin = logicalViewJoin(parentView, Set.of(cond1, cond2), Set.of(joinField));

            // NotNull only covers "id", not "region"
            var idField = expressionField("id", "id");
            var notNullAnnotation = notNullAnnotation(idField);

            var view = createJsonViewWithJoinsAndAnnotations(
                    "main.json",
                    null,
                    Set.of(expressionField("name", "name")),
                    Set.of(viewJoin),
                    Set.of(),
                    Set.of(notNullAnnotation));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // "region" is not NotNull — LEFT JOIN must be retained
            assertThat(sql).contains("left outer join");
        }
    }

    @Nested
    class SourceEvaluationColumn {

        @Test
        void compile_forImplicitViewWithJsonIterator_includesIterColumnAsOutputField() {
            var view = createJsonView("data.json", "$.items[*]", Set.of(expressionField("id", "$.id")));
            var context = EvaluationContext.forImplicitView(null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // __iter projected as an output field for source-level expression evaluation
            assertThat(sql).contains("\"__iter\" \"__iter\"");
        }

        @Test
        void compile_forImplicitViewWithoutIterator_includesIterColumn() {
            // Per RML I/O spec, JSONPath sources without an explicit rml:iterator default to "$"
            // and therefore go through the same iterator-path strategy as explicit iterators.
            // The __iter column is projected so per-row source-evaluation fallback works for
            // expressions that cannot be compiled to SQL.
            var view = createJsonView("data.json", null, Set.of(expressionField("id", "id")));
            var context = EvaluationContext.forImplicitView(null);

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("\"__iter\"");
        }

        @Test
        void compile_defaultContextWithJsonIterator_includesIterColumnAsOutputField() {
            var view = createJsonView("data.json", "$.items[*]", Set.of(expressionField("id", "$.id")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // __iter is always projected for JSON iterator sources so that expressions not compiled
            // to SQL can be evaluated per-row via the source evaluation fallback
            assertThat(sql).contains("\"__iter\" \"__iter\"");
        }

        @Test
        void compile_defaultContextWithCsvSource_doesNotIncludeIterColumn() {
            var view = createCsvView("data.csv", Set.of(expressionField("col1", "column1")));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // CSV sources do not have a source evaluation column
            assertThat(sql).doesNotContain("\"__iter\"");
        }
    }

    @Nested
    class AggregatingJoinCompilation {

        @Test
        void compile_aggregatingSelfJoinSameColumn_producesInlineWindowFunction() {
            // Self-join: parent and child share the same LogicalSource instance, with a
            // same-column join condition. Expected: window-function projection on view_source,
            // no LEFT JOIN clause.
            var childField = expressionField("Sport", "Sport");
            var idField = expressionField("ID", "ID");
            var view = createCsvView("students.csv", Set.of(childField, idField));

            // Parent view shares the same logicalSource (self-join). Extract to a local first so
            // the nested stubbing chain doesn't trip Mockito's UnfinishedStubbingException.
            var sharedSource = view.getViewOn();
            var parentView = mock(LogicalView.class);
            lenient().when(parentView.getViewOn()).thenReturn(sharedSource);
            lenient().when(parentView.getFields()).thenReturn(Set.of(idField));
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var joinField = expressionField("_ref0.ID", "ID");
            var sameSportCondition = joinCondition("Sport", "Sport");
            var viewJoin = logicalViewJoin(parentView, Set.of(sameSportCondition), Set.of(joinField));

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(viewJoin));
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());

            var context = EvaluationContext.forImplicitView(null, Set.of(viewJoin));
            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("list(\"view_source\".\"ID\"")
                    .contains("over (partition by \"view_source\".\"Sport\")")
                    .contains("\"_ref0.ID\"")
                    // No JOIN clause emitted; no aggregating GROUP BY subquery.
                    .doesNotContain("left outer join")
                    .doesNotContain("group by")
                    .doesNotContain("\"parent_0\"");
        }

        @Test
        void compile_aggregatingSelfJoinMultipleSameColumnConditions_producesMultiPartitionWindow() {
            // Two same-column conditions → PARTITION BY both columns (sorted alphabetically).
            var view = createCsvView(
                    "students.csv", Set.of(expressionField("Sport", "Sport"), expressionField("Region", "Region")));

            var sharedSource = view.getViewOn();
            // Construct mocks for parent fields BEFORE the parentView stubbing chain, otherwise
            // expressionField()'s own internal Mockito stubbing trips UnfinishedStubbingException.
            Set<Field> parentFields = Set.of(expressionField("ID", "ID"));
            var parentView = mock(LogicalView.class);
            lenient().when(parentView.getViewOn()).thenReturn(sharedSource);
            lenient().when(parentView.getFields()).thenReturn(parentFields);
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var joinField = expressionField("_ref0.ID", "ID");
            var sportCondition = joinCondition("Sport", "Sport");
            var regionCondition = joinCondition("Region", "Region");
            var viewJoin = logicalViewJoin(parentView, Set.of(sportCondition, regionCondition), Set.of(joinField));

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(viewJoin));
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());

            var context = EvaluationContext.forImplicitView(null, Set.of(viewJoin));
            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql)
                    .contains("partition by \"view_source\".\"Region\", \"view_source\".\"Sport\"")
                    .doesNotContain("left outer join");
        }

        @Test
        void compile_aggregatingSelfJoinSameColumnWithIterableField_fallsBackToLeftJoin() {
            // Self-join + same-column condition, but child view contains an IterableField. The
            // window's PARTITION BY would aggregate over UNNEST-multiplied rows — the guard in
            // isSelfJoinSameColumn must fall back to the aggregating-LEFT-JOIN path.
            var nestedField = expressionField("nested", "nested");
            var iterField = iterableField("items", "$.items[*]", Set.of(nestedField));
            var sportField = expressionField("Sport", "Sport");
            var view = createCsvViewWithMixedFields("students.csv", Set.of(sportField, iterField));

            var sharedSource = view.getViewOn();
            Set<Field> parentFields = Set.of(expressionField("ID", "ID"));
            var parentView = mock(LogicalView.class);
            lenient().when(parentView.getViewOn()).thenReturn(sharedSource);
            lenient().when(parentView.getFields()).thenReturn(parentFields);
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var joinField = expressionField("_ref0.ID", "ID");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition("Sport", "Sport")), Set.of(joinField));

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(viewJoin));
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());

            var context = EvaluationContext.forImplicitView(null, Set.of(viewJoin));
            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("left outer join").contains("group by").doesNotContain("over (partition by");
        }

        @Test
        void compile_aggregatingSelfJoinCrossColumn_fallsBackToLeftJoin() {
            // Same source, but join condition references different columns on each side
            // (child.ID = parent.Sport). The inline window-function rewrite is unsound for
            // cross-column conditions; must fall back to the aggregating-LEFT-JOIN path.
            var view = createCsvView(
                    "students.csv", Set.of(expressionField("Sport", "Sport"), expressionField("ID", "ID")));

            var sharedSource = view.getViewOn();
            Set<Field> parentFields = Set.of(expressionField("Sport", "Sport"));
            var parentView = mock(LogicalView.class);
            lenient().when(parentView.getViewOn()).thenReturn(sharedSource);
            lenient().when(parentView.getFields()).thenReturn(parentFields);
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var joinField = expressionField("_ref0.Sport", "Sport");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition("ID", "Sport")), Set.of(joinField));

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(viewJoin));
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());

            var context = EvaluationContext.forImplicitView(null, Set.of(viewJoin));
            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("left outer join").contains("group by").doesNotContain("over (partition by");
        }

        @Test
        void compile_aggregatingCrossSourceJoin_producesAggregatingLeftJoin() {
            // Parent view's source is a different CSV file. Self-join detection fails; the
            // aggregating-LEFT-JOIN path runs.
            var childField = expressionField("Sport", "Sport");
            var view = createCsvView("students.csv", Set.of(childField));

            var parentView =
                    createCsvView("teams.csv", Set.of(expressionField("Sport", "Sport"), expressionField("ID", "ID")));

            var joinField = expressionField("_ref0.ID", "ID");
            var viewJoin = logicalViewJoin(parentView, Set.of(joinCondition("Sport", "Sport")), Set.of(joinField));

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(viewJoin));
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());

            var context = EvaluationContext.forImplicitView(null, Set.of(viewJoin));
            var sql = DuckDbViewCompiler.compile(view, context).sql();

            assertThat(sql).contains("left outer join").contains("group by").doesNotContain("over (partition by");
        }
    }

    @Nested
    class SourceEvaluationFallback {

        @Test
        void compile_functionFieldWithJsonIterator_skipsFieldAndIncludesIter() {
            var functionField = mock(ExpressionField.class);
            lenient().when(functionField.getFieldName()).thenReturn("computed");
            lenient().when(functionField.getReference()).thenReturn(null);
            lenient().when(functionField.getTemplate()).thenReturn(null);
            lenient().when(functionField.getConstant()).thenReturn(null);
            lenient().when(functionField.getFunctionValue()).thenReturn(mock(TriplesMap.class));

            var regularField = expressionField("id", "$.id");

            var fields = new LinkedHashSet<Field>();
            fields.add(regularField);
            fields.add(functionField);

            var view = createJsonViewWithFields("data.json", "$.items[*]", fields);
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // Regular field is compiled to SQL
            assertThat(sql)
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.id') \"id\"")
                    // Function-based field is NOT in the SQL (skipped for source evaluation fallback)
                    .doesNotContain("\"computed\"")
                    // __iter is included for fallback evaluation
                    .contains("\"__iter\" \"__iter\"");
        }

        @Test
        void compile_functionFieldWithCsvSource_throwsUnsupportedOperationException() {
            var functionField = mock(ExpressionField.class);
            when(functionField.getFieldName()).thenReturn("computed");
            when(functionField.getReference()).thenReturn(null);
            when(functionField.getTemplate()).thenReturn(null);
            when(functionField.getConstant()).thenReturn(null);
            when(functionField.getFunctionValue()).thenReturn(mock(TriplesMap.class));

            var view = createCsvView("data.csv", Set.of(functionField));
            var context = EvaluationContext.defaults();

            // CSV sources have no source evaluation column, so the UnsupportedOperationException
            // is propagated instead of being caught and skipped
            assertThrows(UnsupportedOperationException.class, () -> DuckDbViewCompiler.compile(view, context));
        }

        @Test
        void compile_allFieldsUnsupported_producesQueryWithNoValueFields() {
            var functionField = mock(ExpressionField.class);
            lenient().when(functionField.getFieldName()).thenReturn("computed");
            lenient().when(functionField.getReference()).thenReturn(null);
            lenient().when(functionField.getTemplate()).thenReturn(null);
            lenient().when(functionField.getConstant()).thenReturn(null);
            lenient().when(functionField.getFunctionValue()).thenReturn(mock(TriplesMap.class));

            var view = createJsonViewWithFields("data.json", "$.items[*]", Set.of(functionField));
            var context = EvaluationContext.defaults();

            var sql = DuckDbViewCompiler.compile(view, context).sql();

            // No value fields in the SQL (all skipped)
            assertThat(sql)
                    .doesNotContain("\"computed\"")
                    // __iter is still included for fallback evaluation
                    .contains("\"__iter\" \"__iter\"")
                    // Index column is still present
                    .contains("\"" + DuckDbViewCompiler.INDEX_COLUMN + "\"");
        }
    }

    @Nested
    class WithMapping {

        @Test
        void withMapping_setsAndRemovesThreadLocal() {
            var mapping = mock(io.carml.model.Mapping.class);
            assertThat(DuckDbViewCompiler.currentMapping()).isNull();

            DuckDbViewCompiler.withMapping(
                    mapping,
                    () -> assertThat(DuckDbViewCompiler.currentMapping()).isEqualTo(mapping));

            assertThat(DuckDbViewCompiler.currentMapping()).isNull();
        }

        @Test
        void withMapping_nullMapping_runsActionWithoutBinding() {
            assertThat(DuckDbViewCompiler.currentMapping()).isNull();

            DuckDbViewCompiler.withMapping(
                    null, () -> assertThat(DuckDbViewCompiler.currentMapping()).isNull());

            assertThat(DuckDbViewCompiler.currentMapping()).isNull();
        }

        @Test
        void withMapping_reentrant_outerWins() {
            var outer = mock(io.carml.model.Mapping.class);
            var inner = mock(io.carml.model.Mapping.class);

            DuckDbViewCompiler.withMapping(outer, () -> {
                assertThat(DuckDbViewCompiler.currentMapping()).isSameAs(outer);
                DuckDbViewCompiler.withMapping(inner, () -> {
                    // Re-entrant call must preserve the outer binding so nesting compile / validate
                    // steps inside the action see a stable mapping.
                    assertThat(DuckDbViewCompiler.currentMapping()).isSameAs(outer);
                });
                // Inner call must not have leaked or restored a different binding.
                assertThat(DuckDbViewCompiler.currentMapping()).isSameAs(outer);
            });

            assertThat(DuckDbViewCompiler.currentMapping()).isNull();
        }
    }
}
