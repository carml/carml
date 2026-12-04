package io.carml.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.eclipse.rdf4j.model.IRI;
import org.junit.jupiter.api.Test;

class ParameterDescriptorTest {

    private static final IRI PARAM_IRI = iri("http://example.org/param1");

    @Test
    void constructor_throwsIllegalArgument_givenNullIri() {
        assertThrows(IllegalArgumentException.class, () -> new ParameterDescriptor(null, String.class, true));
    }

    @Test
    void constructor_throwsIllegalArgument_givenNullType() {
        assertThrows(IllegalArgumentException.class, () -> new ParameterDescriptor(PARAM_IRI, null, true));
    }

    @Test
    void constructor_createsInstance_givenValidArguments() {
        var descriptor = new ParameterDescriptor(PARAM_IRI, String.class, true);

        assertThat(descriptor).isNotNull();
    }

    @Test
    void accessors_returnCorrectValues() {
        var descriptor = new ParameterDescriptor(PARAM_IRI, Integer.class, false);

        assertThat(descriptor.parameterIri()).isEqualTo(PARAM_IRI);
        assertThat(descriptor.type()).isEqualTo(Integer.class);
        assertThat(descriptor.required()).isFalse();
    }

    @Test
    void matches_returnsTrue_givenResourceIri() {
        var descriptor = new ParameterDescriptor(PARAM_IRI, String.class, true);

        assertThat(descriptor.matches(PARAM_IRI)).isTrue();
    }

    @Test
    void matches_returnsFalse_givenUnrelatedIri() {
        var descriptor = new ParameterDescriptor(PARAM_IRI, String.class, true);

        assertThat(descriptor.matches(iri("http://example.org/other"))).isFalse();
    }

    @Test
    void matches_returnsTrue_givenPredicateIri() {
        var predicateIri = iri("http://example.org/predicate1");
        var descriptor = new ParameterDescriptor(PARAM_IRI, predicateIri, String.class, true);

        assertThat(descriptor.matches(predicateIri)).isTrue();
        assertThat(descriptor.matches(PARAM_IRI)).isTrue();
    }

    @Test
    void matches_returnsFalse_givenNullCandidate() {
        var descriptor = new ParameterDescriptor(PARAM_IRI, String.class, true);

        assertThat(descriptor.matches(null)).isFalse();
    }

    @Test
    void accessors_returnPredicateIri_whenPresent() {
        var predicateIri = iri("http://example.org/predicate1");
        var descriptor = new ParameterDescriptor(PARAM_IRI, predicateIri, String.class, true);

        assertThat(descriptor.predicateIri()).isEqualTo(predicateIri);
    }
}
