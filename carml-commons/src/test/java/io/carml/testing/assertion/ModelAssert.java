package io.carml.testing.assertion;

import com.google.common.collect.Sets;
import io.carml.util.ModelSerializer;
import org.assertj.core.api.AbstractAssert;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.TreeModel;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.rio.RDFFormat;

public class ModelAssert extends AbstractAssert<ModelAssert, Model> {

    public ModelAssert(Model actual) {
        super(actual, ModelAssert.class);
    }

    public static ModelAssert assertThat(Model actual) {
        return new ModelAssert(actual);
    }

    public ModelAssert isIsomorphicWith(Model expected) {
        isNotNull();
        if (!Models.isomorphic(actual, expected)) {
            failWithMessage(buildIsomorphismDiff(actual, expected));
        }
        return this;
    }

    public ModelAssert isStrictlyEqualTo(Model expected) {
        isNotNull();
        if (!expected.equals(actual)) {
            failWithMessage(buildStrictEqualityDiff(actual, expected));
        }
        return this;
    }

    private static String buildIsomorphismDiff(Model actual, Model expected) {
        var missing = new TreeModel(expected);
        missing.removeAll(actual);

        var unexpected = new TreeModel(actual);
        unexpected.removeAll(expected);

        var diff = new StringBuilder("Expected RDF model isomorphic with:%n%s%n%nbut models were not isomorphic"
                .formatted(serializeNquads(expected)));

        if (!missing.isEmpty()) {
            diff.append("%n%nMissing (expected but not in result):%n".formatted())
                    .append(serializeNquads(missing));
        }

        if (!unexpected.isEmpty()) {
            diff.append("%n%nUnexpected (in result but not expected):%n".formatted())
                    .append(serializeNquads(unexpected));
        }

        if (missing.isEmpty() && unexpected.isEmpty()) {
            diff.append(" (differences are in blank node identity only)");
        }

        return diff.toString();
    }

    private static String buildStrictEqualityDiff(Model actual, Model expected) {
        Sets.SetView<Statement> missing = Sets.difference(expected, actual);
        Sets.SetView<Statement> surplus = Sets.difference(actual, expected);

        return ("Expected model with %d statements but got %d statements.%n%n"
                        + "Statements expected but missing:%n%s%n"
                        + "Statements that were not expected:%n%s")
                .formatted(
                        expected.size(),
                        actual.size(),
                        serializeTrig(new LinkedHashModel(missing)),
                        serializeTrig(new LinkedHashModel(surplus)));
    }

    private static String serializeNquads(Model model) {
        return ModelSerializer.serializeAsRdf(model, RDFFormat.NQUADS);
    }

    private static String serializeTrig(Model model) {
        model.setNamespace("ex", "http://example.org/");
        return ModelSerializer.serializeAsRdf(model, RDFFormat.TRIG)
                .replace("\r\n", System.lineSeparator())
                .replace("\r", System.lineSeparator());
    }
}
