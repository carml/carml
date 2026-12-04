package io.carml.logicalview.directserialization;

import java.nio.file.Path;
import java.util.List;

/**
 * Implemented by a {@link io.carml.logicalview.LogicalViewEvaluatorFactory} whose engine can produce
 * a mapping's statements on its own, writing them to a file without the Java mapping pipeline.
 *
 * <p>A capability of a configured factory, never discovered on its own: it must be the same engine,
 * carrying the same connection, caches and mapping context, that would otherwise have evaluated the
 * views.
 */
public interface DirectSerializationCapability {

    /**
     * Attempts to write every mapping of the set to {@code outputPath}.
     *
     * <p>All or nothing, in both directions: one ineligible mapping refuses the whole set, and the
     * file is left untouched unless the outcome is {@link DirectSerializationOutcome.Written}. There
     * is no partial result to merge — a caller falling back has to produce every mapping again.
     *
     * <p>Blocking: it returns once the output is written, not once it is scheduled.
     *
     * @param requests the mappings to write, which must together be the whole run's output
     * @param format the serialization to write
     * @param globalDedupRequired whether the run needs deduplication across mappings, which no
     *     per-mapping plan can carry
     * @param outputPath the file to write
     * @return what came of it — see {@link DirectSerializationOutcome}
     */
    DirectSerializationOutcome trySerializeToFile(
            List<DirectSerializationRequest> requests,
            OutputFormat format,
            boolean globalDedupRequired,
            Path outputPath);
}
