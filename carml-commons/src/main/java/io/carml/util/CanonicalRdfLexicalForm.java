package io.carml.util;

import jakarta.xml.bind.DatatypeConverter;
import java.nio.ByteBuffer;
import java.time.ZonedDateTime;
import java.time.temporal.TemporalAccessor;
import java.util.function.BiFunction;
import lombok.NoArgsConstructor;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.datatypes.XMLDatatypeUtil;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.XSD;

/**
 * Produces the canonical RDF lexical form of a value for a given datatype.
 *
 * <p>This lives in {@code carml-commons} rather than with the engine because it has two callers in
 * unrelated branches of the module tree — the engine's term generation, and the spillable join's
 * wire format, which has to turn values into strings before the engine ever sees them. It used to be
 * copied into the second one, and the copy drifted several fixes behind: a {@code byte[]} came out
 * as a per-JVM identity hash, a {@link ByteBuffer}'s position and limit were ignored, read-only and
 * direct buffers threw, and a timestamp landing on a whole minute lost its seconds field and was
 * then rejected as invalid {@code xsd:dateTime}.
 *
 * <p>Applying this to a value that is about to cross a string-only boundary and be canonicalized
 * again afterwards is safe and is what the spillable join does: the conversion is idempotent, so a
 * second pass under the same datatype is a no-op. What it cannot recover is the value's Java type,
 * which the string no longer carries — see {@code JoinBlobCodec} for the consequences that has.
 */
@NoArgsConstructor(staticName = "get")
public final class CanonicalRdfLexicalForm implements BiFunction<Object, IRI, String> {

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
