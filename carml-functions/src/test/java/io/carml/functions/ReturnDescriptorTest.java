package io.carml.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.eclipse.rdf4j.model.IRI;
import org.junit.jupiter.api.Test;

class ReturnDescriptorTest {

    private static final IRI OUTPUT_IRI = iri("http://example.org/output1");

    @Test
    void constructor_throwsIllegalArgument_givenNullType() {
        assertThrows(IllegalArgumentException.class, () -> new ReturnDescriptor(OUTPUT_IRI, null));
    }

    @Test
    void constructor_allowsNullIri() {
        var descriptor = new ReturnDescriptor(null, String.class);

        assertThat(descriptor).isNotNull();
        assertThat(descriptor.outputIri()).isNull();
    }

    @Test
    void constructor_createsInstance_givenValidArguments() {
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, String.class);

        assertThat(descriptor.outputIri()).isEqualTo(OUTPUT_IRI);
        assertThat(descriptor.type()).isEqualTo(String.class);
    }

    @Test
    void matches_returnsTrue_givenOutputIri() {
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, String.class);

        assertThat(descriptor.matches(OUTPUT_IRI)).isTrue();
    }

    @Test
    void matches_returnsFalse_givenUnrelatedIri() {
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, String.class);

        assertThat(descriptor.matches(iri("http://example.org/other"))).isFalse();
    }

    @Test
    void matches_returnsFalse_whenOutputIriIsNull() {
        var descriptor = new ReturnDescriptor(null, String.class);

        assertThat(descriptor.matches(iri("http://example.org/other"))).isFalse();
    }

    @Test
    void matches_returnsTrue_givenPredicateIri() {
        var predicateIri = iri("http://example.org/outputPredicate");
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, predicateIri, String.class);

        assertThat(descriptor.matches(predicateIri)).isTrue();
        assertThat(descriptor.matches(OUTPUT_IRI)).isTrue();
    }

    @Test
    void matches_returnsFalse_givenNullCandidate() {
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, String.class);

        assertThat(descriptor.matches(null)).isFalse();
    }

    @Test
    void accessors_returnPredicateIri_whenPresent() {
        var predicateIri = iri("http://example.org/outputPredicate");
        var descriptor = new ReturnDescriptor(OUTPUT_IRI, predicateIri, String.class);

        assertThat(descriptor.predicateIri()).isEqualTo(predicateIri);
    }
}
