package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ReferenceFormulation;
import io.carml.model.impl.CarmlReferenceFormulation;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Guards the schema-interning half of {@link JoinBlobCodec}: that a shape really does stop travelling
 * per row, that every way of declining to intern one still round-trips, and that a blob whose id this
 * registry never issued fails loudly rather than silently losing the datatypes.
 *
 * <p>Round-tripping in general is covered by {@link JoinBlobCodecTest} and
 * {@link JoinBlobCodecDifferentialTest}; what is asserted here is the interning itself, which those
 * two cannot distinguish from the old per-row encoding because both produce identical decoded rows.
 */
class JoinSchemaInterningTest {

    private static final String DATATYPE_IRI = XSD.INTEGER.stringValue();

    private static ReferenceFormulation csv() {
        return CarmlReferenceFormulation.builder().id("http://w3id.org/rml/CSV").build();
    }

    private static Map<String, IRI> datatypes(String field) {
        var datatypes = new LinkedHashMap<String, IRI>();
        datatypes.put(field, XSD.INTEGER);
        return datatypes;
    }

    private static Map<String, ReferenceFormulation> formulations(String field) {
        var formulations = new LinkedHashMap<String, ReferenceFormulation>();
        formulations.put(field, csv());
        return formulations;
    }

    private static Map<String, Object> values(String field, Object value) {
        var values = new LinkedHashMap<String, Object>();
        values.put(field, value);
        return values;
    }

    private static boolean containsUtf8(byte[] haystack, String needle) {
        var probe = needle.getBytes(StandardCharsets.UTF_8);
        outer:
        for (var start = 0; start <= haystack.length - probe.length; start++) {
            for (var offset = 0; offset < probe.length; offset++) {
                if (haystack[start + offset] != probe[offset]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    @Test
    @DisplayName("the datatype IRI is absent from the blob — the whole point of the change")
    void encodeParent_internedShape_doesNotCarryTheDatatypeIri() {
        var codec = new JoinBlobCodec();
        var parent = ViewIteration.of(0, values("n", 1), formulations("n"), datatypes("n"));

        var blob = codec.encodeParent(parent);

        assertThat(containsUtf8(blob, DATATYPE_IRI))
                .describedAs("blob should reference the shape by id, not spell out %s", DATATYPE_IRI)
                .isFalse();
        assertThat(containsUtf8(blob, "http://w3id.org/rml/CSV")).isFalse();
        // The value and its field name are row data and must still be there.
        assertThat(containsUtf8(blob, "n")).isTrue();
    }

    @Test
    @DisplayName("two rows of the same shape intern once and encode to the same size")
    void encodeParent_sameShapeTwice_internsOnce() {
        var registry = new JoinSchemaRegistry();
        var codec = new JoinBlobCodec(registry);

        var first = codec.encodeParent(ViewIteration.of(0, values("n", 1), formulations("n"), datatypes("n")));
        // Fresh map instances with equal content: this is what the evaluator hands over row by row,
        // so interning must be content-based and not merely an identity cache.
        var second = codec.encodeParent(ViewIteration.of(1, values("n", 2), formulations("n"), datatypes("n")));

        assertThat(registry.size()).isEqualTo(1);
        assertThat(second).hasSameSizeAs(first);
    }

    @Test
    @DisplayName("distinct shapes get distinct ids and decode to their own datatypes")
    void encode_distinctShapes_doNotCollide() {
        var registry = new JoinSchemaRegistry();
        var codec = new JoinBlobCodec(registry);

        var typed = codec.decodeParent(
                codec.encodeParent(ViewIteration.of(0, values("n", 1), formulations("n"), datatypes("n"))));
        var untyped = codec.decodeParent(
                codec.encodeParent(ViewIteration.of(1, values("n", 2), formulations("n"), Map.of())));

        assertThat(registry.size()).isEqualTo(2);
        assertThat(typed.getNaturalDatatype("n")).contains(XSD.INTEGER);
        assertThat(untyped.getNaturalDatatype("n")).isEmpty();
    }

    @Test
    @DisplayName("past the cap, shapes go inline and still round-trip")
    void encode_registryFull_fallsBackToInlineAndStillRoundTrips() {
        var registry = new JoinSchemaRegistry(2);
        var codec = new JoinBlobCodec(registry);

        // Three distinct shapes against a cap of two: the third cannot be interned.
        codec.encodeParent(ViewIteration.of(0, values("a", 1), formulations("a"), datatypes("a")));
        codec.encodeParent(ViewIteration.of(1, values("b", 2), formulations("b"), datatypes("b")));
        var overflow = ViewIteration.of(2, values("c", 3), formulations("c"), datatypes("c"));

        var decoded = codec.decodeParent(codec.encodeParent(overflow));

        assertThat(registry.size())
                .describedAs("the cap is what bounds this registry's memory")
                .isEqualTo(2);
        assertThat(decoded.getNaturalDatatype("c")).contains(XSD.INTEGER);
        assertThat(decoded.getFieldReferenceFormulation("c")).isPresent();
        assertThat(containsUtf8(codec.encodeParent(overflow), DATATYPE_IRI))
                .describedAs("an inline shape is written out in full, exactly as before this change")
                .isTrue();
    }

    @Test
    @DisplayName("a child row past the cap round-trips inline too")
    void encodeChild_registryFull_fallsBackToInline() {
        var registry = new JoinSchemaRegistry(1);
        var codec = new JoinBlobCodec(registry);

        codec.encodeChild(new EvaluatedValues(values("a", 1), formulations("a"), datatypes("a")));
        var overflow = new EvaluatedValues(values("b", 2), formulations("b"), datatypes("b"));

        var decoded = codec.decodeChild(codec.encodeChild(overflow));

        assertThat(decoded.naturalDatatypes()).containsEntry("b", XSD.INTEGER);
        assertThat(decoded.referenceFormulations()).containsKey("b");
        assertThat(decoded.values()).containsEntry("b", "2");
    }

    @Test
    @DisplayName("a reference formulation with no id declines interning rather than conflating two blank nodes")
    void encode_formulationWithoutId_fallsBackToInline() {
        var registry = new JoinSchemaRegistry();
        var codec = new JoinBlobCodec(registry);
        var anonymous = new LinkedHashMap<String, ReferenceFormulation>();
        anonymous.put("n", CarmlReferenceFormulation.builder().build());

        var decoded = codec.decodeParent(codec.encodeParent(ViewIteration.of(0, values("n", 1), anonymous, Map.of())));

        assertThat(registry.size()).isZero();
        assertThat(decoded.getFieldReferenceFormulation("n")).isPresent();
    }

    @Test
    @DisplayName("a blob from another registry fails legibly instead of silently losing its datatypes")
    void decode_blobFromAnotherRegistry_throws() {
        var writer = new JoinBlobCodec();
        var blob = writer.encodeParent(ViewIteration.of(0, values("n", 1), formulations("n"), datatypes("n")));
        var stranger = new JoinBlobCodec();

        assertThatThrownBy(() -> stranger.decodeParent(blob))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unknown schema id");
    }

    @Test
    @DisplayName("the identity memo does not leak one row's shape into the next")
    void idFor_alternatingShapes_returnsEachOwnId() {
        var registry = new JoinSchemaRegistry();
        var shapeA = datatypes("a");
        var shapeB = datatypes("b");
        var formulationsA = formulations("a");
        var formulationsB = formulations("b");

        var firstA = registry.idFor(shapeA, formulationsA);
        var firstB = registry.idFor(shapeB, formulationsB);
        var secondA = registry.idFor(shapeA, formulationsA);
        var secondB = registry.idFor(shapeB, formulationsB);

        assertThat(firstA).isNotEqualTo(firstB);
        assertThat(secondA).isEqualTo(firstA);
        assertThat(secondB).isEqualTo(firstB);
        assertThat(registry.size()).isEqualTo(2);
    }

    @Test
    @DisplayName("null-valued shape entries are dropped, so interned and inline shapes agree")
    void schemaOf_nullEntries_areDroppedAsTheWireFormDropsThem() {
        var withNulls = new LinkedHashMap<String, IRI>();
        withNulls.put("present", XSD.INTEGER);
        withNulls.put("absent", null);

        var schema = JoinSchemaRegistry.Schema.of(withNulls, Map.of());

        assertThat(schema.datatypes()).containsOnlyKeys("present");
        assertThat(schema.copiedDatatypes()).containsOnlyKeys("present");
    }
}
