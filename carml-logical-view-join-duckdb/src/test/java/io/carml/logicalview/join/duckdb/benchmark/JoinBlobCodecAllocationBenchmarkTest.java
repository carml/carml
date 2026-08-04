package io.carml.logicalview.join.duckdb.benchmark;

import com.sun.management.ThreadMXBean;
import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;
import io.carml.logicalview.join.duckdb.JoinBlobCodecBenchmarkAccess;
import io.carml.logicalview.join.duckdb.ReferenceArrowBlobCodec;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Allocation benchmark for the join blob codec's move off per-row Arrow IPC.
 *
 * <p>The {@code arrow} arm is the implementation as it shipped, kept verbatim in test sources; the
 * {@code compact} arm is the current one. Both encode and decode the same rows and both consume
 * every result, so the difference is the container format alone. Allocation is measured with
 * {@link ThreadMXBean#getThreadAllocatedBytes(long)}.
 *
 * <p>Row shape matches the spill-join benchmark scenario (S7): a handful of short string fields plus
 * the source-record index key, which is the shape the per-row framing cost is worst for — Arrow IPC
 * charges a fixed schema-plus-metadata block per message regardless of how little the row carries.
 *
 * <p>Excluded from normal test runs; run with:
 *
 * <pre>{@code
 * mvn test -pl carml-logical-view-join-duckdb -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JoinBlobCodecAllocationBenchmarkTest {

    private static final int ROWS = 200_000;

    private static final int WARM_UP_ROWS = 40_000;

    private static final ThreadMXBean THREAD_MX_BEAN = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private final ViewIteration[] parents = IntStream.range(0, ROWS)
            .mapToObj(JoinBlobCodecAllocationBenchmarkTest::parentRow)
            .toArray(ViewIteration[]::new);

    private final EvaluatedValues[] children = IntStream.range(0, ROWS)
            .mapToObj(JoinBlobCodecAllocationBenchmarkTest::childRow)
            .toArray(EvaluatedValues[]::new);

    private static ViewIteration parentRow(int row) {
        var values = new LinkedHashMap<String, Object>();
        values.put("#", row);
        values.put("pid", Integer.toString(row));
        values.put("pname", "parent_" + row);
        var datatypes = Map.of("#", XSD.INTEGER, "pid", XSD.STRING);
        return ViewIteration.of(row, values, Map.of(), datatypes);
    }

    private static EvaluatedValues childRow(int row) {
        var values = new LinkedHashMap<String, Object>();
        values.put("#", row);
        values.put("cid", Integer.toString(row));
        values.put("cname", "child_" + row);
        values.put("pref", Integer.toString(row % 60_000));
        return new EvaluatedValues(values, Map.of(), Map.of("#", XSD.INTEGER));
    }

    private record Measure(long allocatedBytes, long millis, long blobBytes) {

        double bytesPerRow() {
            return allocatedBytes / (double) ROWS;
        }

        double blobBytesPerRow() {
            return blobBytes / (double) ROWS;
        }
    }

    /**
     * Encodes then decodes every row, returning the total blob size. The decoded rows are touched
     * into a separate accumulator so neither decode can be optimized away — deliberately not summed
     * into the byte total, which is a reported metric and a gated one.
     */
    private long roundTrip(int count, boolean arrow) {
        long blobBytes = 0;
        long touched = 0;
        for (var row = 0; row < count; row++) {
            var parentBlob = arrow
                    ? ReferenceArrowBlobCodec.encodeParent(parents[row])
                    : JoinBlobCodecBenchmarkAccess.encodeParent(parents[row]);
            var childBlob = arrow
                    ? ReferenceArrowBlobCodec.encodeChild(children[row])
                    : JoinBlobCodecBenchmarkAccess.encodeChild(children[row]);
            blobBytes += parentBlob.length + childBlob.length;

            var parent = arrow
                    ? ReferenceArrowBlobCodec.decodeParent(parentBlob)
                    : JoinBlobCodecBenchmarkAccess.decodeParent(parentBlob);
            var child = arrow
                    ? ReferenceArrowBlobCodec.decodeChild(childBlob)
                    : JoinBlobCodecBenchmarkAccess.decodeChild(childBlob);
            touched += parent.getKeys().size() + child.values().size();
        }
        if (touched == 0) {
            throw new IllegalStateException("decoded rows carried no fields — the arms are not doing the work");
        }
        return blobBytes;
    }

    private Measure measure(Supplier<Long> arm) {
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();
        var bytesBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
        var nanosBefore = System.nanoTime();
        var blobBytes = arm.get();
        var millis = (System.nanoTime() - nanosBefore) / 1_000_000;
        var bytes = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId) - bytesBefore;
        return new Measure(bytes, millis, blobBytes);
    }

    private static Measure cheaper(Measure first, Measure second) {
        return first.allocatedBytes() <= second.allocatedBytes() ? first : second;
    }

    private static Measure dearer(Measure first, Measure second) {
        return first.allocatedBytes() >= second.allocatedBytes() ? first : second;
    }

    @Test
    void compactCodec_allocatesFarLessThanPerRowArrowIpc() {
        roundTrip(WARM_UP_ROWS, true);
        roundTrip(WARM_UP_ROWS, false);

        // Two rounds with the arm order swapped, so no order-dependent effect is charged to one arm;
        // the worst compact round is reported against the best arrow round.
        var arrowA = measure(() -> roundTrip(ROWS, true));
        var compactA = measure(() -> roundTrip(ROWS, false));
        var compactB = measure(() -> roundTrip(ROWS, false));
        var arrowB = measure(() -> roundTrip(ROWS, true));

        var arrow = cheaper(arrowA, arrowB);
        var compact = dearer(compactA, compactB);

        LOG.info("");
        LOG.info("=== join blob codec, {} parent+child round trips ===", ROWS);
        LOG.info("  arrow   A {} | B {} B/row", arrowA.bytesPerRow(), arrowB.bytesPerRow());
        LOG.info("  compact A {} | B {} B/row", compactA.bytesPerRow(), compactB.bytesPerRow());
        LOG.info(
                "  arrow    {} B allocated  {} B/row  {} blob B/row  {} ms",
                arrow.allocatedBytes(),
                arrow.bytesPerRow(),
                arrow.blobBytesPerRow(),
                arrow.millis());
        LOG.info(
                "  compact  {} B allocated  {} B/row  {} blob B/row  {} ms",
                compact.allocatedBytes(),
                compact.bytesPerRow(),
                compact.blobBytesPerRow(),
                compact.millis());
        LOG.info(
                "  delta: {}% less allocated, {}% smaller blobs, {}x faster",
                Math.round(100.0 * (arrow.allocatedBytes() - compact.allocatedBytes()) / arrow.allocatedBytes()),
                Math.round(100.0 * (arrow.blobBytes() - compact.blobBytes()) / arrow.blobBytes()),
                compact.millis() == 0 ? "n/a" : "%.1f".formatted(arrow.millis() / (double) compact.millis()));

        // Thresholds sit well below the measured saving, so these are not noise detectors.
        assertThat(compact.allocatedBytes())
                .as("the compact codec must allocate an order of magnitude less")
                .isLessThan(arrow.allocatedBytes() / 10);
        assertThat(compact.blobBytes())
                .as("the compact codec must produce far smaller blobs")
                .isLessThan(arrow.blobBytes() / 10);
    }
}
