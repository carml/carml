package io.carml.logicalview.join.duckdb;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;

/**
 * Exposes the package-private {@link JoinBlobCodec} to the allocation benchmark, which lives in a
 * {@code benchmark} sub-package because that is the path the surefire exclusion keys on.
 *
 * <p>Pure delegation — it exists only so the benchmark can reach the codec without widening the
 * codec's own visibility.
 *
 * <p>One shared codec, because that is what production does: {@code DuckDbJoinExecutor} owns exactly
 * one, and a blob's schema id is only resolvable by the registry that issued it. Sharing it here also
 * keeps the benchmark measuring the steady state — the shape is interned on the first row, exactly as
 * it is after the first row of a real join.
 */
public final class JoinBlobCodecBenchmarkAccess {

    private static final JoinBlobCodec CODEC = new JoinBlobCodec();

    private JoinBlobCodecBenchmarkAccess() {}

    public static byte[] encodeParent(ViewIteration parent) {
        return CODEC.encodeParent(parent);
    }

    public static byte[] encodeChild(EvaluatedValues child) {
        return CODEC.encodeChild(child);
    }

    public static ViewIteration decodeParent(byte[] bytes) {
        return CODEC.decodeParent(bytes);
    }

    public static EvaluatedValues decodeChild(byte[] bytes) {
        return CODEC.decodeChild(bytes);
    }
}
