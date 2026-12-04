package io.carml.logicalview;

import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.ReferenceFormulation;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamException;
import java.io.Serial;
import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.eclipse.rdf4j.model.IRI;

class DefaultViewIteration implements ViewIteration, Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int index;

    private final transient Map<String, Object> values;

    private final transient Map<String, ReferenceFormulation> referenceFormulations;

    private final transient Map<String, IRI> naturalDatatypes;

    /**
     * Source evaluation is intentionally transient — it holds a reference to runtime resolver state
     * (record evaluators) that cannot meaningfully be reconstituted after deserialization. Join
     * parent iterations are constructed with a {@code null} sourceEvaluation by the evaluator's
     * default {@link EvaluationContext}, so this is a no-op for the spill-to-disk path.
     */
    private final transient ExpressionEvaluation sourceEvaluation;

    DefaultViewIteration(
            int index,
            Map<String, Object> values,
            Map<String, ReferenceFormulation> referenceFormulations,
            Map<String, IRI> naturalDatatypes) {
        this(index, values, referenceFormulations, naturalDatatypes, null);
    }

    /**
     * Takes ownership of the given maps: they are stored by reference rather than copied, which is
     * what keeps the evaluator's per-row path free of a second copy of each map.
     *
     * <p>The invariant this rests on is <em>not</em> that each caller has just built the maps — the
     * evaluator's main call site hands over maps that were built several operators upstream and stay
     * reachable from their {@code EvaluatedValues} (and, on the same-source parent path, from a
     * materialized child list that outlives the row). It is that <b>no code in the evaluator ever
     * mutates a map once it has been placed in an {@code EvaluatedValues}</b>: every derivation —
     * {@code mergeEvaluatedValues}, {@code projectToViewIteration}, {@code extendWithNullJoinFields},
     * {@code matchAndExtendAggregating} — builds fresh maps instead. Sharing a map between a row and
     * its source is therefore safe; mutating one would not be.
     *
     * <p>External callers go through {@link ViewIteration#of}, which copies first because it cannot
     * make that assumption about a caller it does not control.
     */
    DefaultViewIteration(
            int index,
            Map<String, Object> values,
            Map<String, ReferenceFormulation> referenceFormulations,
            Map<String, IRI> naturalDatatypes,
            ExpressionEvaluation sourceEvaluation) {
        this.index = index;
        // Wrapped rather than copied via Map.copyOf, which rejects the null values that left-join
        // no-match fields carry. The wrapper is kept because getKeys() hands this map's key set to
        // callers, so it is the one map that escapes the class.
        this.values = Collections.unmodifiableMap(values);
        // The other two are stored bare. No accessor returns them — getFieldReferenceFormulation and
        // getNaturalDatatype hand back an Optional of a single entry — so a wrapper would guard
        // nothing observable while costing an allocation per row, which is what this class exists to
        // avoid. Add wrappers here if either map ever becomes reachable from a public accessor.
        this.referenceFormulations = referenceFormulations;
        this.naturalDatatypes = naturalDatatypes;
        this.sourceEvaluation = sourceEvaluation;
    }

    @Override
    public Optional<Object> getValue(String key) {
        return Optional.ofNullable(values.get(key));
    }

    @Override
    public int getIndex() {
        return index;
    }

    @Override
    public Set<String> getKeys() {
        return values.keySet();
    }

    @Override
    public Optional<ReferenceFormulation> getFieldReferenceFormulation(String key) {
        return Optional.ofNullable(referenceFormulations.get(key));
    }

    @Override
    public Optional<IRI> getNaturalDatatype(String key) {
        return Optional.ofNullable(naturalDatatypes.get(key));
    }

    @Override
    public Optional<ExpressionEvaluation> getSourceEvaluation() {
        return Optional.ofNullable(sourceEvaluation);
    }

    @Serial
    private Object writeReplace() {
        return new SerializationProxy(this);
    }

    @Serial
    private void readObject(ObjectInputStream in) throws InvalidObjectException {
        // Forces use of the SerializationProxy via writeReplace; never read the original directly.
        throw new InvalidObjectException("Use SerializationProxy");
    }

    private static final class SerializationProxy implements Serializable {

        @Serial
        private static final long serialVersionUID = 1L;

        private final int index;

        // Values are produced by RML resolvers and are always one of String, Boolean, Number,
        // or null — all Serializable. The Map<String, Object> declared type cannot express this
        // statically, but the API contract is enforced by the resolver layer.
        @SuppressWarnings("java:S1948")
        private final LinkedHashMap<String, Object> values;

        // The declared Map<String, String> type (from ReferenceFormulationCodec.toIris) is an
        // interface and not statically Serializable, but the codec always returns a
        // LinkedHashMap instance — Serializable and insertion-order preserving — so the field is
        // safe on the serialization wire.
        @SuppressWarnings("serial")
        private final Map<String, String> referenceFormulationIris;

        private final LinkedHashMap<String, IRI> naturalDatatypes;

        SerializationProxy(DefaultViewIteration source) {
            this.index = source.index;
            this.values = new LinkedHashMap<>(source.values);
            this.referenceFormulationIris = ReferenceFormulationCodec.toIris(source.referenceFormulations);
            this.naturalDatatypes = new LinkedHashMap<>(source.naturalDatatypes);
        }

        @Serial
        private Object readResolve() throws ObjectStreamException {
            return new DefaultViewIteration(
                    index,
                    values,
                    ReferenceFormulationCodec.fromIris(referenceFormulationIris),
                    naturalDatatypes,
                    null);
        }
    }
}
