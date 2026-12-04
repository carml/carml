package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * How one term of one statement is produced from a row.
 *
 * <p>Every string a recipe carries is the <em>raw</em> term string: an IRI without its angle
 * brackets, a lexical form without its quotes or escapes. Adding those is the serializer's job, and
 * keeping it there is what stops the SQL and Java outputs from drifting apart one escape at a time.
 */
public sealed interface TermRecipe {

    /** The view fields this recipe reads, in encounter order. */
    List<String> referencedFields();

    record ConstantIri(String iri) implements TermRecipe {

        public ConstantIri {
            Objects.requireNonNull(iri, "iri must not be null");
        }

        @Override
        public List<String> referencedFields() {
            return List.of();
        }
    }

    record ConstantLiteral(String lexicalForm, Optional<String> language, Optional<String> datatypeIri)
            implements TermRecipe {

        public ConstantLiteral {
            Objects.requireNonNull(lexicalForm, "lexicalForm must not be null");
            Objects.requireNonNull(language, "language must not be null");
            Objects.requireNonNull(datatypeIri, "datatypeIri must not be null");
        }

        @Override
        public List<String> referencedFields() {
            return List.of();
        }
    }

    record TemplateIri(List<TemplatePart> parts) implements TermRecipe {

        public TemplateIri {
            parts = List.copyOf(parts);
        }

        @Override
        public List<String> referencedFields() {
            return fieldsOf(parts);
        }
    }

    record TemplateLiteral(List<TemplatePart> parts, Optional<String> language, Optional<String> datatypeIri)
            implements TermRecipe {

        public TemplateLiteral {
            parts = List.copyOf(parts);
            Objects.requireNonNull(language, "language must not be null");
            Objects.requireNonNull(datatypeIri, "datatypeIri must not be null");
        }

        @Override
        public List<String> referencedFields() {
            return fieldsOf(parts);
        }
    }

    record ReferenceLiteral(String field, Optional<String> language, Optional<String> datatypeIri)
            implements TermRecipe {

        public ReferenceLiteral {
            Objects.requireNonNull(field, "field must not be null");
            Objects.requireNonNull(language, "language must not be null");
            Objects.requireNonNull(datatypeIri, "datatypeIri must not be null");
        }

        @Override
        public List<String> referencedFields() {
            return List.of(field);
        }
    }

    private static List<String> fieldsOf(List<TemplatePart> parts) {
        return parts.stream()
                .flatMap(part ->
                        part instanceof TemplatePart.FieldRef fieldRef ? Stream.of(fieldRef.field()) : Stream.empty())
                .distinct()
                .toList();
    }
}
