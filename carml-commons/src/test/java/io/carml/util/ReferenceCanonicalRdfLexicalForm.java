package io.carml.util;

import jakarta.xml.bind.DatatypeConverter;
import java.nio.ByteBuffer;
import java.time.ZonedDateTime;
import java.time.temporal.TemporalAccessor;
import java.util.function.BiFunction;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.datatypes.XMLDatatypeUtil;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.XSD;

/**
 * The conversion exactly as it stood in {@code carml-engine} before it moved here. Kept so
 * {@link CanonicalRdfLexicalFormDifferentialTest} can prove the move changed nothing about
 * {@link CanonicalRdfLexicalForm#apply}, rather than asserting it — a copy of this conversion having
 * silently drifted four fixes behind the original is the whole reason there is now one owner.
 *
 * <p>The only edit is the exception type, which could not come along: the original threw
 * {@code CarmlMapperException}, which lives in {@code carml-rdf-mapper} — a module that depends on
 * this one.
 */
final class ReferenceCanonicalRdfLexicalForm implements BiFunction<Object, IRI, String> {

    @Override
    public String apply(Object value, IRI datatype) {
        try {
            if (datatype != null) {
                if (datatype.equals(XSD.HEXBINARY) && value instanceof byte[] bytes) {
                    return DatatypeConverter.printHexBinary(bytes);
                } else if (datatype.equals(XSD.HEXBINARY) && value instanceof ByteBuffer byteBuffer) {
                    // Honour position()/limit() — array() ignores them and exposes the entire
                    // backing array (also throws on direct/read-only buffers).
                    var slice = new byte[byteBuffer.remaining()];
                    byteBuffer.duplicate().get(slice);
                    return DatatypeConverter.printHexBinary(slice);
                } else if (value instanceof TemporalAccessor temporalAccessor) {
                    // MySQL R2DBC wraps TIMESTAMP values in ZonedDateTime with the session
                    // timezone, but TIMESTAMP is semantically timezone-unaware. Strip the zone
                    // to produce timezone-free xsd:dateTime canonical form.
                    if (temporalAccessor instanceof ZonedDateTime zdt) {
                        temporalAccessor = zdt.toLocalDateTime();
                    }
                    var lexicalForm = Values.literal(temporalAccessor).stringValue();
                    return XMLDatatypeUtil.normalize(lexicalForm, datatype);
                } else if (CoreDatatype.from(datatype).isXSDDatatype()) {
                    return XMLDatatypeUtil.normalize(value.toString(), datatype);
                }
            }
        } catch (RuntimeException exception) {
            throw new RdfLexicalFormException(
                    "Failed to normalize value '%s' with datatype '%s'".formatted(value, datatype), exception);
        }

        return value.toString();
    }
}
