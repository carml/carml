package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import io.carml.model.ChildMap;
import io.carml.model.ExpressionField;
import io.carml.model.ExpressionMap;
import io.carml.model.Field;
import io.carml.model.Template;
import io.carml.model.impl.CarmlTemplate;
import java.util.List;
import java.util.Set;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Values;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DuckDbSourceStrategyTest {

    private static final String CTE_ALIAS = "view_source";

    private static final String ITER_COLUMN = "__iter";

    @SuppressWarnings("UnstableApiUsage")
    private static final org.jooq.DSLContext CTX = DSL.using(SQLDialect.DUCKDB);

    private static <T extends ExpressionMap> T stubAsRdf(T exprMap) {
        lenient().when(exprMap.asRdf()).thenReturn(new LinkedHashModel());
        lenient().when(exprMap.getAsResource()).thenReturn(Values.bnode());
        return exprMap;
    }

    private static ChildMap referenceChildMap(String reference) {
        var childMap = mock(ChildMap.class);
        lenient().when(childMap.getReference()).thenReturn(reference);
        return childMap;
    }

    private static ChildMap templateChildMap(CarmlTemplate.Segment... segments) {
        var template = mock(Template.class);
        lenient().when(template.getSegments()).thenReturn(List.of(segments));
        var childMap = mock(ChildMap.class);
        lenient().when(childMap.getTemplate()).thenReturn(template);
        return childMap;
    }

    private static ChildMap constantChildMap(String value) {
        var childMap = mock(ChildMap.class);
        lenient()
                .when(childMap.getConstant())
                .thenReturn(SimpleValueFactory.getInstance().createLiteral(value));
        return childMap;
    }

    @Nested
    class ColumnStrategyTests {

        private final ColumnSourceStrategy strategy =
                new ColumnSourceStrategy(CTE_ALIAS, ColumnSourceStrategy.TypeCompanionMode.NONE);

        @Test
        void isMultiValuedReference_alwaysReturnsFalse() {
            assertThat(strategy.isMultiValuedReference("items")).isFalse();
            assertThat(strategy.isMultiValuedReference("$.items[*]")).isFalse();
            assertThat(strategy.isMultiValuedReference(null)).isFalse();
        }

        @Test
        void compileFieldReference_producesQualifiedColumnRef() {
            var result = strategy.compileFieldReference("name", DSL.name("name"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"view_source\".\"name\" \"name\"");
        }

        @Test
        void compileTemplateReference_producesQualifiedColumnRef() {
            var result = strategy.compileTemplateReference("id");
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"view_source\".\"id\"");
        }

        @Test
        void compileNestedFieldReference_producesUnnestAliasQualifiedRef() {
            var result = strategy.compileNestedFieldReference("item", "type", DSL.quotedName("item.item_type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"item\".\"type\" \"item.item_type\"");
        }

        @Test
        void compileUnnestTable_rootLevel_producesLateralUnnestWithOrdinal() {
            var result = strategy.compileUnnestTable("items", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(\"view_source\".\"items\")")
                    .contains("range(len(\"view_source\".\"items\"))")
                    .contains("\"__ord\"");
        }

        @Test
        void compileUnnestTable_nestedLevel_producesLateralUnnestWithOrdinal() {
            var result = strategy.compileUnnestTable("details", "item", false, "detail");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(\"item\".\"details\")")
                    .contains("range(len(\"item\".\"details\"))")
                    .contains("\"__ord\"");
        }

        @Test
        void resolveJoinChildExpression_referenceChildMap_producesQualifiedColumnRef() {
            var result = strategy.resolveJoinChildExpression(referenceChildMap("dept_id"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"view_source\".\"dept_id\"");
        }

        @Test
        void resolveJoinChildExpression_constantChildMap_producesStringLiteral() {
            var result = strategy.resolveJoinChildExpression(constantChildMap("human"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("'human'");
        }

        @Test
        void resolveJoinChildExpression_templateChildMap_producesConcat() {
            var template = templateChildMap(
                    new CarmlTemplate.TextSegment("prefix-"), new CarmlTemplate.ExpressionSegment(0, "id"));
            var result = strategy.resolveJoinChildExpression(template);
            var sql = CTX.select(result).getSQL();
            assertThat(sql)
                    .contains("'prefix-'")
                    .contains("\"view_source\".\"id\"")
                    .contains("||");
        }

        @Test
        void resolveJoinChildExpression_unsupportedExpressionMap_throws() {
            var emptyMap = stubAsRdf(mock(ExpressionMap.class));
            assertThrows(UnsupportedOperationException.class, () -> strategy.resolveJoinChildExpression(emptyMap));
        }

        @Test
        void compileFieldTypeReference_withoutTypeCompanions_producesCastNull() {
            var result = strategy.compileFieldTypeReference("name", DSL.quotedName("name.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("cast(null as varchar) \"name.__type\"");
        }

        @Test
        void compileFieldTypeReference_withInnerViewMode_producesColumnProjection() {
            var viewOnViewStrategy =
                    new ColumnSourceStrategy(CTE_ALIAS, ColumnSourceStrategy.TypeCompanionMode.INNER_VIEW);
            var result = viewOnViewStrategy.compileFieldTypeReference("name", DSL.quotedName("name.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"view_source\".\"name.__type\" \"name.__type\"");
        }

        @Test
        void compileNestedFieldTypeReference_withoutTypeCompanions_producesCastNull() {
            var result = strategy.compileNestedFieldTypeReference("item", "type", DSL.quotedName("item.type.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("cast(null as varchar) \"item.type.__type\"");
        }

        @Test
        void compileNestedFieldTypeReference_withInnerViewMode_producesColumnProjection() {
            var viewOnViewStrategy =
                    new ColumnSourceStrategy(CTE_ALIAS, ColumnSourceStrategy.TypeCompanionMode.INNER_VIEW);
            var result = viewOnViewStrategy.compileNestedFieldTypeReference(
                    "item", "type", DSL.quotedName("item.type.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"item\".\"type.__type\" \"item.type.__type\"");
        }

        @Test
        void compileFieldTypeReference_sqlTypeof_producesTypeofExpression() {
            var sqlStrategy = new ColumnSourceStrategy(CTE_ALIAS, ColumnSourceStrategy.TypeCompanionMode.SQL_TYPEOF);
            var result = sqlStrategy.compileFieldTypeReference("age", DSL.quotedName("age.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("typeof(\"view_source\".\"age\") \"age.__type\"");
        }

        @Test
        void compileNestedFieldTypeReference_sqlTypeof_producesTypeofExpression() {
            var sqlStrategy = new ColumnSourceStrategy(CTE_ALIAS, ColumnSourceStrategy.TypeCompanionMode.SQL_TYPEOF);
            var result =
                    sqlStrategy.compileNestedFieldTypeReference("item", "price", DSL.quotedName("item.price.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("typeof(\"item\".\"price\") \"item.price.__type\"");
        }
    }

    @Nested
    class JsonIteratorStrategyTests {

        private JsonIteratorSourceStrategy createStrategy(Set<ExpressionField> fields) {
            @SuppressWarnings("unchecked")
            var fieldSet = (Set<Field>) (Set<?>) fields;
            return JsonIteratorSourceStrategy.create(fieldSet, CTE_ALIAS, ITER_COLUMN);
        }

        private ExpressionField expressionField(String fieldName, String reference) {
            var field = mock(ExpressionField.class);
            lenient().when(field.getFieldName()).thenReturn(fieldName);
            lenient().when(field.getReference()).thenReturn(reference);
            return field;
        }

        @Test
        void isMultiValuedReference_withTerminalArrayWildcard_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.items[*]")).isTrue();
        }

        @Test
        void isMultiValuedReference_withMidPathArrayWildcard_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.people[*].name")).isTrue();
        }

        @Test
        void isMultiValuedReference_withDoubleMidPathWildcard_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.departments[*].employees[*].name"))
                    .isTrue();
        }

        @Test
        void isMultiValuedReference_withFilterExpression_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.people[?(@.age>18)]")).isTrue();
        }

        @Test
        void isMultiValuedReference_withDeepScan_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$..name")).isTrue();
        }

        @Test
        void isMultiValuedReference_withChildWildcard_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.*")).isTrue();
        }

        @Test
        void isMultiValuedReference_withSlice_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.items[0:3]")).isTrue();
        }

        @Test
        void isMultiValuedReference_withIndexUnion_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.items[0,2]")).isTrue();
        }

        @Test
        void isMultiValuedReference_withNameUnion_returnsTrue() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$['name','age']")).isTrue();
        }

        @Test
        void isMultiValuedReference_withoutArrayWildcard_returnsFalse() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.name")).isFalse();
            assertThat(strategy.isMultiValuedReference("name")).isFalse();
        }

        @Test
        void isMultiValuedReference_withNull_returnsFalse() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference(null)).isFalse();
        }

        @Test
        void isMultiValuedReference_withInvalidJsonPathSyntax_returnsFalse() {
            var strategy = createStrategy(Set.of());
            assertThat(strategy.isMultiValuedReference("$.students[*]]")).isFalse();
        }

        @Test
        void compileFieldReference_withInvalidRelativeReference_throwsIllegalArgument() {
            var strategy = createStrategy(Set.of());
            var name = DSL.name("field");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> strategy.compileFieldReference("Dhkef;esfkdleshfjdls;fk", name));
        }

        @Test
        void compileFieldReference_producesJsonExtractString() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileFieldReference("name", DSL.name("name"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_extract_string(\"view_source\".\"__iter\", 'name') \"name\"");
        }

        @Test
        void compileTemplateReference_producesJsonExtractString() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileTemplateReference("id");
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_extract_string(\"view_source\".\"__iter\", 'id')");
        }

        @Test
        void compileNestedFieldReference_producesJsonExtractStringFromUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileNestedFieldReference("item", "type", DSL.quotedName("item.item_type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_extract_string(\"item\".\"unnest\", 'type') \"item.item_type\"");
        }

        @Test
        void compileUnnestTable_rootLevelWithoutArrayIterator_producesLateralListValueWithOrdinal() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.address", CTE_ALIAS, true, "addr");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(list_value(json_extract(\"view_source\".\"__iter\", '$.address')))")
                    .contains("list_value(0)")
                    .contains("\"__ord\"");
        }

        @Test
        void compileUnnestTable_nestedLevelWithArrayIterator_producesLateralJsonExtractFromUnnestWithOrdinal() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.details[*]", "item", false, "detail");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"item\".\"unnest\", '$.details[*]'))")
                    .contains("range(len(json_extract(\"item\".\"unnest\", '$.details[*]')))")
                    .contains("\"__ord\"");
        }

        @Test
        void compileUnnestTable_nestedLevelWithoutArrayIterator_producesLateralListValueFromUnnestWithOrdinal() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.address", "item", false, "addr");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(list_value(json_extract(\"item\".\"unnest\", '$.address')))")
                    .contains("list_value(0)")
                    .contains("\"__ord\"");
        }

        @Test
        void compileUnnestTable_withMidPathWildcard_producesLateralUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.departments[*].name", CTE_ALIAS, true, "dept_name");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.departments[*].name'))")
                    .contains("range(len(json_extract(\"view_source\".\"__iter\", '$.departments[*].name')))")
                    .contains("\"__ord\"")
                    // Must NOT fall through to the single-value list_value branch
                    .doesNotContain("list_value");
        }

        @Test
        void compileUnnestTable_withMidPathChildWildcard_producesLateralUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.obj.*.label", CTE_ALIAS, true, "label");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("json_extract(\"view_source\".\"__iter\", '$.obj.*.label')")
                    .contains("\"__ord\"")
                    .doesNotContain("list_value");
        }

        @Test
        void compileUnnestTable_withDeepScan_producesUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$..name", CTE_ALIAS, true, "names");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("json_extract(\"view_source\".\"__iter\", '$..name')")
                    .contains("\"__ord\"");
        }

        @ParameterizedTest
        @CsvSource({"$.*,'$.*',children", "$.obj.*,'$.obj.*',values", "$.items[*],'$.items[*]',item"})
        void compileUnnestTable_withWildcardIterator_producesLateralUnnest(
                String iterator, String expectedPath, String fieldName) {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable(iterator, CTE_ALIAS, true, fieldName);
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("json_extract(\"view_source\".\"__iter\", '%s')".formatted(expectedPath))
                    .contains("\"__ord\"");
        }

        @Test
        void compileUnnestTable_withSlice_producesOrdinalFilteredUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[0:3]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("\"__ord\" >= 0 AND \"__ord\" < 3")
                    .contains("row_number() over() - 1");
        }

        @Test
        void compileUnnestTable_withSliceStartOnly_producesOrdinalFilteredFromStart() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[1:]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("\"__ord\" >= 1")
                    .doesNotContain("\"__ord\" <")
                    .contains("row_number() over() - 1");
        }

        @Test
        void compileUnnestTable_withSliceEndOnly_producesOrdinalFilteredToEnd() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[:2]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("\"__ord\" < 2")
                    .doesNotContain("\"__ord\" >=")
                    .contains("row_number() over() - 1");
        }

        @Test
        void compileUnnestTable_withSliceBothNull_producesNormalUnnest() {
            var strategy = createStrategy(Set.of());
            var withSlice = strategy.compileUnnestTable("$.items[:]", CTE_ALIAS, true, "item");
            var withWildcard = strategy.compileUnnestTable("$.items[*]", CTE_ALIAS, true, "item");
            var sliceSql = CTX.selectFrom(withSlice).getSQL();
            var wildcardSql = CTX.selectFrom(withWildcard).getSQL();
            assertThat(sliceSql).isEqualTo(wildcardSql);
        }

        @Test
        void compileUnnestTable_withSliceStep_producesModuloFilter() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[0:5:2]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("\"__ord\" >= 0 AND \"__ord\" < 5")
                    .contains("(\"__ord\" - 0) % 2 = 0")
                    .contains("row_number() over() - 1");
        }

        @Test
        void compileUnnestTable_withStepOnly_producesModuloFilter() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[::2]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("(\"__ord\" - 0) % 2 = 0")
                    .contains("row_number() over() - 1")
                    // No start/end bounds
                    .doesNotContain("\"__ord\" >=")
                    .doesNotContain("\"__ord\" <");
        }

        @Test
        void compileUnnestTable_withStartAndStep_producesStartAndModuloFilter() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[1::3]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("\"__ord\" >= 1")
                    .contains("(\"__ord\" - 1) % 3 = 0")
                    .doesNotContain("\"__ord\" <");
        }

        @Test
        void compileUnnestTable_withNegativeStartSlice_producesLenExpression() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[-2:]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("len(json_extract(")
                    .contains("\"__ord\" >= len(json_extract(")
                    .contains("+ -2")
                    .contains("row_number() over() - 1")
                    .doesNotContain("\"__ord\" <");
        }

        @Test
        void compileUnnestTable_withNegativeEndSlice_producesLenExpression() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[:-1]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("\"__ord\" < len(json_extract(")
                    .contains("+ -1")
                    .contains("row_number() over() - 1")
                    .doesNotContain("\"__ord\" >=");
        }

        @Test
        void compileUnnestTable_withBothNegativeSliceBounds_producesLenExpressions() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[-3:-1]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("\"__ord\" >= len(json_extract(")
                    .contains("+ -3")
                    .contains("\"__ord\" < len(json_extract(")
                    .contains("+ -1");
        }

        @Test
        void compileUnnestTable_withIndexUnion_producesOrdinalFilteredUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[0,2,5]", CTE_ALIAS, true, "item");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("unnest(json_extract(\"view_source\".\"__iter\", '$.items[*]'))")
                    .contains("IN (0, 2, 5)")
                    .contains("row_number() over() - 1");
        }

        @Test
        void compileUnnestTable_withNameUnion_producesKeyExtractionUnnest() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.obj['name','age']", CTE_ALIAS, true, "field");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    .contains("json_extract(\"view_source\".\"__iter\", '$.obj.name')")
                    .contains("json_extract(\"view_source\".\"__iter\", '$.obj.age')")
                    .contains("list_value(")
                    .contains("range(2)");
        }

        @Test
        void compileUnnestTable_withFilterExpression_passesRawJsonPathToDuckDb() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileUnnestTable("$.items[?(@.active==true)]", CTE_ALIAS, true, "items");
            var sql = CTX.selectFrom(result).getSQL();
            assertThat(sql)
                    .contains("LATERAL")
                    // Raw JSONPath with filter is passed through so DuckDB applies the filter natively
                    .contains("json_extract(\"view_source\".\"__iter\", '$.items[?(@.active==true)]')")
                    .contains("\"__ord\"");
        }

        @Test
        void compileFieldTypeReference_producesJsonType() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileFieldTypeReference("name", DSL.quotedName("name.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_type(\"view_source\".\"__iter\", 'name') \"name.__type\"");
        }

        @Test
        void compileNestedFieldTypeReference_producesJsonTypeFromUnnest() {
            var strategy = createStrategy(Set.of());
            var result =
                    strategy.compileNestedFieldTypeReference("item", "type", DSL.quotedName("item.item_type.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_type(\"item\".\"unnest\", 'type') \"item.item_type.__type\"");
        }

        @Test
        void resolveJoinChildExpression_withMapping_producesJsonExtractString() {
            var strategy = createStrategy(Set.of(expressionField("dept_id", "department_id")));
            var result = strategy.resolveJoinChildExpression(referenceChildMap("dept_id"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("json_extract_string(\"view_source\".\"__iter\", 'department_id')");
        }

        @Test
        void resolveJoinChildExpression_withoutMapping_producesDirectColumnRef() {
            var strategy = createStrategy(Set.of(expressionField("other_field", "other_ref")));
            var result = strategy.resolveJoinChildExpression(referenceChildMap("dept_id"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("\"view_source\".\"dept_id\"");
        }

        @Test
        void resolveJoinChildExpression_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of(expressionField("code", "$['Country Code']")));
            var result = strategy.resolveJoinChildExpression(referenceChildMap("code"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }

        @Test
        void resolveJoinChildExpression_constantChildMap_producesStringLiteral() {
            var strategy = createStrategy(Set.of());
            var result = strategy.resolveJoinChildExpression(constantChildMap("human"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("'human'");
        }

        @Test
        void resolveJoinChildExpression_templateChildMap_producesConcat() {
            var strategy = createStrategy(Set.of(expressionField("id", "$.id")));
            var template = templateChildMap(
                    new CarmlTemplate.TextSegment("prefix-"), new CarmlTemplate.ExpressionSegment(0, "$.id"));
            var result = strategy.resolveJoinChildExpression(template);
            var sql = CTX.select(result).getSQL();
            assertThat(sql)
                    .contains("'prefix-'")
                    .contains("json_extract_string(\"view_source\".\"__iter\", '$.id')")
                    .contains("||");
        }

        @Test
        void resolveJoinChildExpression_unsupportedExpressionMap_throws() {
            var strategy = createStrategy(Set.of());
            var emptyMap = stubAsRdf(mock(ExpressionMap.class));
            assertThrows(UnsupportedOperationException.class, () -> strategy.resolveJoinChildExpression(emptyMap));
        }

        @Test
        void compileFieldReference_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileFieldReference("$['Country Code']", DSL.name("code"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }

        @Test
        void compileTemplateReference_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileTemplateReference("$['Country Code']");
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }

        @Test
        void compileNestedFieldReference_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileNestedFieldReference("item", "$['Country Code']", DSL.quotedName("item.code"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }

        @Test
        void compileFieldTypeReference_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileFieldTypeReference("$['Country Code']", DSL.quotedName("code.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }

        @Test
        void compileNestedFieldTypeReference_withBracketNotation_normalizes() {
            var strategy = createStrategy(Set.of());
            var result = strategy.compileNestedFieldTypeReference(
                    "item", "$['Country Code']", DSL.quotedName("item.code.__type"));
            var sql = CTX.select(result).getSQL();
            assertThat(sql).contains("$.\"Country Code\"").doesNotContain("$['Country Code']");
        }
    }

    @Nested
    class NormalizeBracketNotationTests {

        @Test
        void normalizeBracketNotation_simpleBracket_convertsToQuotedDot() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$['Country Code']"))
                    .isEqualTo("$.\"Country Code\"");
        }

        @Test
        void normalizeBracketNotation_chainedBrackets_convertsAll() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$['key1']['key2']"))
                    .isEqualTo("$.\"key1\".\"key2\"");
        }

        @Test
        void normalizeBracketNotation_mixedDotAndBracket_convertsBracketOnly() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$.foo['bar']"))
                    .isEqualTo("$.foo.\"bar\"");
        }

        @Test
        void normalizeBracketNotation_escapedBraces_unescapesRmlSequences() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$['\\{Name\\}']"))
                    .isEqualTo("$.\"{Name}\"");
        }

        @Test
        void normalizeBracketNotation_noBrackets_passesThrough() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$.simple"))
                    .isEqualTo("$.simple");
        }

        @Test
        void normalizeBracketNotation_mixedBracketAndDotWithSpaces_convertsCorrectly() {
            assertThat(JsonIteratorSourceStrategy.normalizeBracketNotation("$['ISO 3166']"))
                    .isEqualTo("$.\"ISO 3166\"");
        }
    }
}
