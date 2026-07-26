package io.carml.engine.rdf.util;

import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.rdf.cc.RdfContainer;
import io.carml.engine.rdf.cc.RdfList;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import lombok.experimental.UtilityClass;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;

/**
 * Recognizes the collection-valued terms ({@link RdfList}, {@link RdfContainer}) among a record's
 * mapped values, so the {@code instanceof} ladder that does it lives in one place instead of three.
 *
 * <p>There are deliberately <b>two</b> ways to ask, because the engine currently does both and they
 * are not interchangeable:
 *
 * <ul>
 *   <li>{@link #scopedCollectionResult} applies the surrounding graphs via {@code withGraphs}, so
 *       the collection's structural triples land in those graphs. This is what the statement path
 *       does, for subjects and for predicate-object results alike.
 *   <li>{@link #collectionResult} returns the term as-is, unscoped. This is what the byte path does
 *       for collection <em>subjects</em>.
 * </ul>
 *
 * <p>That difference is a known defect, not a design: see Task 10.25 in
 * {@code plans/carml-lv-redesign/epics/10-hot-path-throughput-hardening.md}. It is named here rather
 * than unified so the divergence is visible at the call sites and so fixing it is a one-word change
 * at the one site that has it wrong — collapsing the two would silently change output.
 */
@UtilityClass
public class CollectionResults {

    /**
     * Returns {@code mappedValue} as a collection result if it is one, without applying any graph
     * scoping.
     *
     * @param mappedValue the mapped value to inspect
     * @return the {@link RdfList} or {@link RdfContainer}, or {@code null} if it is neither
     */
    public static MappingResult<Statement> collectionResult(MappedValue<? extends Value> mappedValue) {
        if (mappedValue instanceof RdfList<? extends Value> rdfList) {
            return rdfList;
        } else if (mappedValue instanceof RdfContainer<? extends Value> rdfContainer) {
            return rdfContainer;
        } else {
            return null;
        }
    }

    /**
     * Returns {@code mappedValue} as a collection result if it is one, scoped to {@code graphs} so
     * its structural triples are emitted in them. An empty {@code graphs} yields the term unchanged.
     *
     * @param mappedValue the mapped value to inspect
     * @param graphs the graphs to scope a found collection to
     * @return the scoped {@link RdfList} or {@link RdfContainer}, or {@code null} if it is neither
     */
    public static MappingResult<Statement> scopedCollectionResult(
            MappedValue<? extends Value> mappedValue, Set<MappedValue<Resource>> graphs) {
        if (mappedValue instanceof RdfList<? extends Value> rdfList) {
            return graphs.isEmpty() ? rdfList : rdfList.withGraphs(graphs);
        } else if (mappedValue instanceof RdfContainer<? extends Value> rdfContainer) {
            return graphs.isEmpty() ? rdfContainer : rdfContainer.withGraphs(graphs);
        } else {
            return null;
        }
    }

    /**
     * Appends the graph-scoped collection results among {@code values} to {@code collected},
     * allocating the list only when there is something to put in it.
     *
     * <p>Uses {@code null} rather than an empty list or an {@link java.util.Optional} as the
     * "nothing yet" state — a deliberate exception to the project's null-safety convention, so a
     * record whose values hold no collection (the overwhelmingly common case) allocates nothing at
     * all. Callers are expected to null-check before use, not to propagate it.
     *
     * @param collected the results collected so far, or {@code null} when none were found yet
     * @param values the mapped values to scan
     * @param graphs the graphs to scope any found collection to
     * @return {@code collected}, a newly allocated list, or {@code null} when nothing was found
     */
    public static List<MappingResult<Statement>> appendScopedCollectionResults(
            List<MappingResult<Statement>> collected,
            Collection<? extends MappedValue<? extends Value>> values,
            Set<MappedValue<Resource>> graphs) {
        var target = collected;
        for (var value : values) {
            var collectionResult = scopedCollectionResult(value, graphs);
            if (collectionResult != null) {
                if (target == null) {
                    target = new ArrayList<>();
                }
                target.add(collectionResult);
            }
        }
        return target;
    }
}
