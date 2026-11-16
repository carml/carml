package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.model.DatabaseSource;
import io.carml.model.DcatDistribution;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.FileSource;
import io.carml.model.LogicalSource;
import io.carml.model.ReferenceFormulation;
import io.carml.model.Source;
import io.carml.model.source.csvw.CsvwDialect;
import io.carml.model.source.csvw.CsvwTable;
import io.carml.vocab.Rdf;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

@SuppressWarnings("UnstableApiUsage")
class DuckDbSourceHandlerTest {

    private static final String CTE_ALIAS = "view_source";

    @Nested
    class ForFormulation {

        @Test
        void qlJsonPath_returnsJsonPathHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Ql.JsonPath);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(JsonPathSourceHandler.class);
        }

        @Test
        void rmlJsonPath_returnsJsonPathHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Rml.JsonPath);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(JsonPathSourceHandler.class);
        }

        @Test
        void qlCsv_returnsCsvHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Ql.Csv);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(CsvSourceHandler.class);
        }

        @Test
        void rmlCsv_returnsCsvHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Rml.Csv);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(CsvSourceHandler.class);
        }

        @Test
        void qlRdb_returnsSqlHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Ql.Rdb);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(SqlSourceHandler.class);
        }

        @Test
        void rmlSql2008Table_returnsSqlHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Rml.SQL2008Table);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(SqlSourceHandler.class);
        }

        @Test
        void rmlSql2008Query_returnsSqlHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Rml.SQL2008Query);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(SqlSourceHandler.class);
        }

        @Test
        void rmlRdb_returnsSqlHandler() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Rml.Rdb);

            assertThat(result).isPresent();
            assertThat(result.get()).isInstanceOf(SqlSourceHandler.class);
        }

        @Test
        void qlXPath_returnsEmpty() {
            var result = DuckDbSourceHandler.forFormulation(Rdf.Ql.XPath);

            assertThat(result).isEmpty();
        }

        @Test
        void unknownIri_returnsEmpty() {
            var unknownIri = SimpleValueFactory.getInstance().createIRI("http://example.org/unknown");
            var result = DuckDbSourceHandler.forFormulation(unknownIri);

            assertThat(result).isEmpty();
        }
    }

    @Nested
    class JsonPathHandlerIsCompatible {

        private final JsonPathSourceHandler handler = new JsonPathSourceHandler();

        @Test
        void fileSource_returnsTrue() {
            var logicalSource = mockLogicalSourceWithFileSource("data.json");

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @Test
        void dcatDistribution_returnsTrue() {
            // URL-resolvable sources are accepted at compatibility-check time; the actual fetch
            // happens later during compileSource via the active DuckDbHttpSourceCache.
            var distribution = mock(DcatDistribution.class);
            when(distribution.getDownloadUrl())
                    .thenReturn(SimpleValueFactory.getInstance().createIRI("http://example.com/data.json"));
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(distribution);

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @Test
        void streamSource_returnsFalse() {
            var source = mock(Source.class);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(source);

            assertThat(handler.isCompatible(logicalSource)).isFalse();
        }

        @ParameterizedTest
        @NullSource
        @ValueSource(strings = {"   ", "$.store..price"})
        void variousIterators_returnTrue(String iterator) {
            var logicalSource = mockLogicalSourceWithFileSource("data.json");
            when(logicalSource.getIterator()).thenReturn(iterator);

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }
    }

    @Nested
    class CsvHandlerIsCompatible {

        private final CsvSourceHandler handler = new CsvSourceHandler();

        @Test
        void fileSource_returnsTrue() {
            var logicalSource = mockLogicalSourceWithFileSource("data.csv");

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @Test
        void csvwTableSource_returnsTrue() {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn("data.csv");
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(csvwTable);

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @Test
        void dcatDistribution_returnsTrue() {
            // Symmetric with JsonPath: URL-resolvable sources pass compatibility for the CSV
            // handler too, in case a DCAT distribution is mapped through rml:CSV.
            var distribution = mock(DcatDistribution.class);
            when(distribution.getDownloadUrl())
                    .thenReturn(SimpleValueFactory.getInstance().createIRI("http://example.com/data.csv"));
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(distribution);

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @Test
        void streamSource_returnsFalse() {
            var source = mock(Source.class);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(source);

            assertThat(handler.isCompatible(logicalSource)).isFalse();
        }
    }

    @Nested
    class CompressionAndEncodingIsCompatible {

        static Stream<DuckDbSourceHandler> fileHandlers() {
            return Stream.of(new CsvSourceHandler(), new JsonPathSourceHandler());
        }

        @Test
        void csvGzipWithGzFileName_returnsTrue() {
            var logicalSource = mockLogicalSourceWithFileSource("data.csv.gz", Rdf.Rml.gzip, null);

            assertThat(new CsvSourceHandler().isCompatible(logicalSource)).isTrue();
        }

        @Test
        void jsonGzipWithGzFileName_returnsFalse() {
            var logicalSource = mockLogicalSourceWithFileSource("data.json.gz", Rdf.Rml.gzip, null);

            assertThat(new JsonPathSourceHandler().isCompatible(logicalSource)).isFalse();
        }

        @Test
        void csvwTableGzipWithGzUrl_returnsTrue() {
            var csvwTable = mock(CsvwTable.class);
            lenient().when(csvwTable.getUrl()).thenReturn("data.csv.gz");
            lenient().when(csvwTable.getCompression()).thenReturn(Rdf.Rml.gzip);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(csvwTable);

            assertThat(new CsvSourceHandler().isCompatible(logicalSource)).isTrue();
        }

        @Test
        void csvGzipWithoutGzFileName_returnsTrue() {
            var logicalSource = mockLogicalSourceWithFileSource("export", Rdf.Rml.gzip, null);

            assertThat(new CsvSourceHandler().isCompatible(logicalSource)).isTrue();
        }

        @ParameterizedTest
        @MethodSource("fileHandlers")
        void archiveCompressions_returnFalse(DuckDbSourceHandler handler) {
            for (var compression : List.of(Rdf.Rml.zip, Rdf.Rml.targz, Rdf.Rml.tarxz)) {
                var logicalSource = mockLogicalSourceWithFileSource("data.gz", compression, null);

                assertThat(handler.isCompatible(logicalSource))
                        .as("compression %s", compression)
                        .isFalse();
            }
        }

        @ParameterizedTest
        @MethodSource("fileHandlers")
        void noCompressionAndUtf8_returnsTrue(DuckDbSourceHandler handler) {
            var logicalSource = mockLogicalSourceWithFileSource("data", Rdf.Rml.none, Rdf.Rml.UTF_8);

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }

        @ParameterizedTest
        @MethodSource("fileHandlers")
        void utf16_returnsFalse(DuckDbSourceHandler handler) {
            var logicalSource = mockLogicalSourceWithFileSource("data", null, Rdf.Rml.UTF_16);

            assertThat(handler.isCompatible(logicalSource)).isFalse();
        }

        private static LogicalSource mockLogicalSourceWithFileSource(String url, IRI compression, IRI encoding) {
            var fileSource = mock(FileSource.class);
            lenient().when(fileSource.getUrl()).thenReturn(url);
            lenient().when(fileSource.getCompression()).thenReturn(compression);
            lenient().when(fileSource.getEncoding()).thenReturn(encoding);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(fileSource);
            return logicalSource;
        }
    }

    @Nested
    class SqlHandlerIsCompatible {

        private final SqlSourceHandler handler = new SqlSourceHandler();

        @Test
        void alwaysReturnsTrue() {
            var logicalSource = newLogicalSourceMock();

            assertThat(handler.isCompatible(logicalSource)).isTrue();
        }
    }

    @Nested
    class JsonPathHandlerCompileSource {

        private final JsonPathSourceHandler handler = new JsonPathSourceHandler();

        @Test
        void iteratorSource_producesJsonExtractUnnest() {
            var logicalSource = mockLogicalSourceWithFileSource("data.json");
            when(logicalSource.getIterator()).thenReturn("$.people[*]");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("json_extract");
            assertThat(result.sourceSql()).contains("unnest");
            assertThat(result.sourceSql()).contains("read_text");
            assertThat(result.strategy()).isInstanceOf(JsonIteratorSourceStrategy.class);
        }

        @ParameterizedTest
        @NullSource
        @ValueSource(strings = {"", "   "})
        void missingIterator_defaultsToRootPath(String iterator) {
            // Per RML I/O spec, JSONPath sources without an explicit rml:iterator default to "$"
            // (the root JSON node), treating the entire document as a single iteration.
            var logicalSource = mockLogicalSourceWithFileSource("data.json");
            when(logicalSource.getIterator()).thenReturn(iterator);
            var refFormulation = mock(ReferenceFormulation.class);
            when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.JsonPath);
            when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("json_extract");
            assertThat(result.sourceSql()).contains("unnest");
            assertThat(result.sourceSql()).contains("read_text");
            assertThat(result.sourceSql()).contains("'$'");
            assertThat(result.sourceSql()).doesNotContain("read_json_auto");
            assertThat(result.strategy()).isInstanceOf(JsonIteratorSourceStrategy.class);
        }

        @Test
        void explicitIterator_stillUsesIteratorPath() {
            // Regression sentinel: the default-iterator change must not shadow explicit iterators.
            var logicalSource = mockLogicalSourceWithFileSource("data.json");
            when(logicalSource.getIterator()).thenReturn("$.people[*]");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("'$.people[*]'");
            assertThat(result.sourceSql()).doesNotContain("read_json_auto");
            assertThat(result.strategy()).isInstanceOf(JsonIteratorSourceStrategy.class);
        }

        @Test
        void parquetFile_producesReadParquet() {
            var logicalSource = mockLogicalSourceWithFileSource("data.parquet");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_parquet");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void iteratorWithFilter_producesWhereClause() {
            var logicalSource = mockLogicalSourceWithFileSource("data.json");
            when(logicalSource.getIterator()).thenReturn("$.people[?(@.active==true)]");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("where");
            assertThat(result.strategy()).isInstanceOf(JsonIteratorSourceStrategy.class);
        }
    }

    @Nested
    class CsvHandlerCompileSource {

        private final CsvSourceHandler handler = new CsvSourceHandler();

        @Test
        void csvFile_producesReadCsvAllVarchar() {
            var logicalSource = mockLogicalSourceWithFileSource("data.csv");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("all_varchar = true");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void parquetFile_producesReadParquet() {
            var logicalSource = mockLogicalSourceWithFileSource("data.parquet");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_parquet");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void csvwTableWithDelimiter_producesReadCsvWithDelim() {
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", mockDialect(";", null, null), Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("delim = ");
            assertThat(result.sourceSql()).contains(";");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void csvwTableWithQuoteChar_producesReadCsvWithQuote() {
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", mockDialect(null, "'", null), Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("quote = ");
            assertThat(result.sourceSql()).contains("'");
        }

        @Test
        void csvwTableWithEncoding_producesReadCsvWithEncoding() {
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", mockDialect(null, null, "UTF-8"), Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("encoding = ");
            assertThat(result.sourceSql()).contains("UTF-8");
        }

        @Test
        void csvwTableWithNullValues_producesReadCsvWithNullstr() {
            var logicalSource =
                    mockLogicalSourceWithCsvwTable("data.csv", mockDialect(";", null, null), Set.of("NULL"));
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("nullstr = ");
            assertThat(result.sourceSql()).contains("NULL");
        }

        @Test
        void csvwTableWithoutDialect_producesReadCsvAllVarchar() {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn("data.csv");
            when(csvwTable.getDialect()).thenReturn(null);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getSource()).thenReturn(csvwTable);
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("read_csv(");
            assertThat(result.sourceSql()).contains("all_varchar = true");
        }

        @Test
        void csvwTableWithTrim_producesWrappedTrimQuery() {
            var dialect = mockDialect(null, null, null);
            when(dialect.trim()).thenReturn(true);
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", dialect, Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("trim(columns(*)");
            assertThat(result.sourceSql()).contains("read_csv(");
        }

        @Test
        void csvwTableWithCommentPrefix_producesReadCsvWithComment() {
            var dialect = mockDialect(null, null, null);
            when(dialect.getCommentPrefix()).thenReturn("#");
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", dialect, Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("comment = ");
            assertThat(result.sourceSql()).contains("#");
        }

        @Test
        void csvwTableWithAllVarchar_alwaysIncluded() {
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", mockDialect(";", null, null), Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("all_varchar = true");
        }

        @Test
        void csvwTableWithSkipRows_producesReadCsvWithSkip() {
            var dialect = mockDialect(null, null, null);
            when(dialect.getSkipRows()).thenReturn(2);
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", dialect, Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("skip = 2");
        }

        @Test
        void csvwTableWithDoubleQuoteFalse_producesBackslashEscape() {
            var dialect = mockDialect(null, null, null);
            when(dialect.getDoubleQuote()).thenReturn("false");
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", dialect, Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("escape = ");
        }

        @Test
        void csvwTableWithMultipleNullValues_producesNullstrList() {
            var logicalSource =
                    mockLogicalSourceWithCsvwTable("data.csv", mockDialect(";", null, null), Set.of("NULL", "N/A"));
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("nullstr = [");
        }

        @Test
        void csvwTableWithNoNullValues_producesSentinelNullstr() {
            var logicalSource = mockLogicalSourceWithCsvwTable("data.csv", mockDialect(";", null, null), Set.of());
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains(CsvSourceHandler.NO_NULL_SENTINEL);
        }
    }

    @Nested
    class SqlHandlerCompileSource {

        private final SqlSourceHandler handler = new SqlSourceHandler();

        @Test
        void querySource_wrapsAsSubquery() {
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn("SELECT * FROM people");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).isEqualTo("(SELECT * FROM people)");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void tableNameSource_producesQuotedName() {
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn("employees");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("employees");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void databaseSource_wrapsAsSubquery() {
            var dbSource = mock(DatabaseSource.class);
            when(dbSource.getQuery()).thenReturn("SELECT id, name FROM departments");
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn(null);
            when(logicalSource.getSource()).thenReturn(dbSource);
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).isEqualTo("(SELECT id, name FROM departments)");
            assertThat(result.strategy()).isInstanceOf(ColumnSourceStrategy.class);
        }

        @Test
        void blankQuery_fallsThroughToTableName() {
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn("   ");
            when(logicalSource.getTableName()).thenReturn("employees");
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).contains("employees");
        }

        @Test
        void blankTableName_fallsThroughToDatabaseSource() {
            var dbSource = mock(DatabaseSource.class);
            when(dbSource.getQuery()).thenReturn("SELECT 1");
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn("  ");
            when(logicalSource.getSource()).thenReturn(dbSource);
            var fields = Set.<Field>of(expressionField("name", "name"));

            var result = handler.compileSource(logicalSource, fields, CTE_ALIAS);

            assertThat(result.sourceSql()).isEqualTo("(SELECT 1)");
        }

        @Test
        void noQueryOrTableName_throws() {
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn(null);
            when(logicalSource.getSource()).thenReturn(null);
            var fields = Set.<Field>of(expressionField("name", "name"));

            assertThrows(IllegalArgumentException.class, () -> handler.compileSource(logicalSource, fields, CTE_ALIAS));
        }

        @Test
        void databaseSourceWithNullQuery_throws() {
            var dbSource = mock(DatabaseSource.class);
            when(dbSource.getQuery()).thenReturn(null);
            var logicalSource = newLogicalSourceMock();
            when(logicalSource.getQuery()).thenReturn(null);
            when(logicalSource.getTableName()).thenReturn(null);
            when(logicalSource.getSource()).thenReturn(dbSource);
            var fields = Set.<Field>of(expressionField("name", "name"));

            assertThrows(IllegalArgumentException.class, () -> handler.compileSource(logicalSource, fields, CTE_ALIAS));
        }
    }

    @Nested
    class CompileFilterCondition {

        private static final String COLUMN = "__iter";

        @Test
        void compileFilterCondition_andFilter_producesAndCondition() {
            var filter = new JsonPathAnalyzer.AndFilter(
                    new JsonPathAnalyzer.GreaterThanNum("$.a", BigDecimal.ONE),
                    new JsonPathAnalyzer.LessThanNum("$.b", BigDecimal.TEN));

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql).contains("and");
        }

        @Test
        void compileFilterCondition_orFilter_producesOrCondition() {
            var filter = new JsonPathAnalyzer.OrFilter(
                    new JsonPathAnalyzer.GreaterThanNum("$.a", BigDecimal.ONE),
                    new JsonPathAnalyzer.LessThanNum("$.b", BigDecimal.TEN));

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql).contains("or");
        }

        @Test
        void compileFilterCondition_notFilter_producesNotCondition() {
            var filter = new JsonPathAnalyzer.NotFilter(new JsonPathAnalyzer.EqualBool("$.active", true));

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql).contains("not");
        }

        @Test
        void compileFilterCondition_lengthCompare_producesLengthSql() {
            var filter = new JsonPathAnalyzer.LengthCompare("$.tags", JsonPathAnalyzer.CompOp.GT, new BigDecimal("2"));

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql)
                    .contains("json_array_length")
                    .contains("json_extract_string")
                    .contains("CASE")
                    .contains("> 2");
        }

        @Test
        void compileFilterCondition_fullMatch_producesRegexpFullMatch() {
            var filter = new JsonPathAnalyzer.FullMatch("$.name", "foo.*");

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql)
                    .contains("regexp_full_match")
                    .contains("json_extract_string")
                    .contains("foo.*");
        }

        @Test
        void compileFilterCondition_partialMatch_producesRegexpMatches() {
            var filter = new JsonPathAnalyzer.PartialMatch("$.name", "bar");

            var condition = JsonPathSourceHandler.compileFilterCondition(filter, COLUMN);
            var sql = DSL.using(SQLDialect.DUCKDB).renderInlined(condition);

            assertThat(sql)
                    .contains("regexp_matches")
                    .contains("json_extract_string")
                    .contains("bar");
        }
    }

    // --- Test helpers ---

    private static LogicalSource mockLogicalSourceWithFileSource(String url) {
        var fileSource = mock(FileSource.class);
        when(fileSource.getUrl()).thenReturn(url);
        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getSource()).thenReturn(fileSource);
        return logicalSource;
    }

    private static LogicalSource mockLogicalSourceWithCsvwTable(
            String url, CsvwDialect dialect, Set<Object> nullValues) {
        var csvwTable = mock(CsvwTable.class);
        when(csvwTable.getUrl()).thenReturn(url);
        when(csvwTable.getDialect()).thenReturn(dialect);
        when(csvwTable.getCsvwNulls()).thenReturn(nullValues);
        var logicalSource = newLogicalSourceMock();
        when(logicalSource.getSource()).thenReturn(csvwTable);
        return logicalSource;
    }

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

    private static CsvwDialect mockDialect(String delimiter, String quoteChar, String encoding) {
        var dialect = mock(CsvwDialect.class);
        when(dialect.getDelimiter()).thenReturn(delimiter);
        when(dialect.getQuoteChar()).thenReturn(quoteChar);
        when(dialect.getEncoding()).thenReturn(encoding);
        when(dialect.hasHeader()).thenReturn(true);
        when(dialect.getHeaderRowCount()).thenReturn(1);
        when(dialect.getCommentPrefix()).thenReturn(null);
        when(dialect.getDoubleQuote()).thenReturn(null);
        when(dialect.getSkipRows()).thenReturn(0);
        when(dialect.trim()).thenReturn(false);
        return dialect;
    }

    private static ExpressionField expressionField(String fieldName, String reference) {
        var field = mock(ExpressionField.class);
        when(field.getFieldName()).thenReturn(fieldName);
        when(field.getReference()).thenReturn(reference);
        return field;
    }

    @Nested
    class NormalizeChildWildcard {

        @Test
        void normalizeChildWildcard_childWildcard_replacedWithArrayWildcard() {
            assertThat(JsonPathSourceHandler.normalizeChildWildcard("$.items.*"))
                    .isEqualTo("$.items[*]");
        }

        @Test
        void normalizeChildWildcard_multipleChildWildcards_allReplaced() {
            assertThat(JsonPathSourceHandler.normalizeChildWildcard("$.a.*.b.*"))
                    .isEqualTo("$.a[*].b[*]");
        }

        @Test
        void normalizeChildWildcard_noWildcards_unchangedPath() {
            assertThat(JsonPathSourceHandler.normalizeChildWildcard("$.items")).isEqualTo("$.items");
        }

        @Test
        void normalizeChildWildcard_arrayWildcard_unchangedPath() {
            assertThat(JsonPathSourceHandler.normalizeChildWildcard("$.items[*]"))
                    .isEqualTo("$.items[*]");
        }
    }
}
