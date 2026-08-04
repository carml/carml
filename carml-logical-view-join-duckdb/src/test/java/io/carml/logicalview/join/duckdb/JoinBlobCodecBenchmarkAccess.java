package io.carml.logicalview.join.duckdb;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;

/**
 * Exposes the package-private {@link JoinBlobCodec} to the allocation benchmark, which lives in a
 * {@code benchmark} sub-package because that is the path the surefire exclusion keys on.
 *
 * <p>Pure delegation — it exists only so the benchmark can reach the codec without widening the
 * codec's own visibility.
 */
public final class JoinBlobCodecBenchmarkAccess {

    private JoinBlobCodecBenchmarkAccess() {}

    public static byte[] encodeParent(ViewIteration parent) {
        return JoinBlobCodec.encodeParent(parent);
    }

    public static byte[] encodeChild(EvaluatedValues child) {
        return JoinBlobCodec.encodeChild(child);
    }

    public static ViewIteration decodeParent(byte[] bytes) {
        return JoinBlobCodec.decodeParent(bytes);
    }

    public static EvaluatedValues decodeChild(byte[] bytes) {
        return JoinBlobCodec.decodeChild(bytes);
    }
}
