package io.carml.logicalview.directserialization;

import java.util.Objects;

/**
 * One piece of a template: either text the mapping wrote, or a field whose value is substituted for
 * it. Only field values are ever transformed; the mapping's own text is emitted verbatim.
 */
public sealed interface TemplatePart {

    record Literal(String text) implements TemplatePart {
        public Literal {
            Objects.requireNonNull(text, "text must not be null");
        }
    }

    record FieldRef(String field) implements TemplatePart {
        public FieldRef {
            Objects.requireNonNull(field, "field must not be null");
        }
    }
}
