package io.carml.engine.rdf.benchmark;

import static io.carml.engine.rdf.util.MappedStatements.*;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.rdf.MappedStatement;
import io.carml.engine.rdf.RdfMappedValue;
import io.carml.output.NTriplesTermEncoder;
import io.carml.util.Fluxes;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.*;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Flux;

/**
 * Allocation benchmark for the single-combination shortcut in the cartesian-product factories.
 *
 * <p>The arms differ only in how a record's per-POM sources are built: {@code fromStream} wraps the
 * stream methods the way the call sites used to, {@code shortcut} calls the factories as they now
 * stand. Both drain fully, so the encoder work is paid identically and the delta is the stream
 * machinery. Allocation is measured with {@link ThreadMXBean#getThreadAllocatedBytes(long)}.
 *
 * <p>Excluded from normal test runs; run with:
 *
 * <pre>{@code
 * mvn test -pl carml-engine -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CartesianProductSourceAllocationBenchmarkTest {

    private static final int RECORDS = 1_000_000;

    private static final int WARM_UP_RECORDS = 200_000;

    /** Predicate-object maps per record, matching the flat 5-POM benchmark mapping. */
    private static final int POM_COUNT = 5;

    private static final ValueFactory VALUE_FACTORY = SimpleValueFactory.getInstance();

    private static final ThreadMXBean THREAD_MX_BEAN = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private static final UnaryOperator<Resource> IDENTITY_GRAPH_MODIFIER = graph -> graph;

    private record Measure(long allocatedBytes, long millis, long emitted) {

        double bytesPerRecord() {
            return allocatedBytes / (double) RECORDS;
        }
    }

    /** A distinct subject per record, one predicate and object per POM. */
    private record RecordTerms(
            Set<MappedValue<Resource>> subjects,
            List<Set<MappedValue<IRI>>> predicates,
            List<List<MappedValue<? extends Value>>> objects) {}

    private static RecordTerms termsFor(int record) {
        Set<MappedValue<Resource>> subjects =
                Set.of(RdfMappedValue.of(VALUE_FACTORY.createIRI("http://example.org/item/" + record)));

        var predicates = IntStream.range(0, POM_COUNT)
                .mapToObj(pom -> Set.of(RdfMappedValue.of(VALUE_FACTORY.createIRI("http://example.org/p" + pom))))
                .toList();

        var objects = IntStream.range(0, POM_COUNT)
                .mapToObj(pom -> List.<MappedValue<? extends Value>>of(
                        RdfMappedValue.of(VALUE_FACTORY.createLiteral("value " + record + "/" + pom))))
                .toList();

        return new RecordTerms(subjects, predicates, objects);
    }

    /** One source per POM, concatenated, sharing an encoder — as RdfTriplesMapper.mapToBytes does. */
    private static Flux<byte[]> byteRecord(RecordTerms terms, NTriplesTermEncoder encoder, boolean shortcut) {
        var sources = new ArrayList<Flux<byte[]>>(POM_COUNT);
        for (var pom = 0; pom < POM_COUNT; pom++) {
            var predicates = terms.predicates().get(pom);
            var objects = terms.objects().get(pom);
            if (shortcut) {
                sources.add(cartesianProductBytesFlux(
                        terms.subjects(), predicates, objects, Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false));
            } else {
                sources.add(Flux.fromStream(() -> streamCartesianProductBytes(
                        terms.subjects(), predicates, objects, Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false)));
            }
        }
        return Fluxes.concatSequential(sources);
    }

    private static Flux<MappingResult<Statement>> statementRecord(RecordTerms terms, boolean shortcut) {
        var sources = new ArrayList<Flux<MappingResult<Statement>>>(POM_COUNT);
        for (var pom = 0; pom < POM_COUNT; pom++) {
            var predicates = terms.predicates().get(pom);
            var objects = terms.objects().get(pom);
            if (shortcut) {
                sources.add(cartesianProductMappedStatementsFlux(
                        terms.subjects(), predicates, objects, Set.of(), IDENTITY_GRAPH_MODIFIER, VALUE_FACTORY));
            } else {
                sources.add(Flux.fromStream(() -> streamCartesianProductMappedStatements(
                        terms.subjects(), predicates, objects, Set.of(), IDENTITY_GRAPH_MODIFIER, VALUE_FACTORY)));
            }
        }
        return Fluxes.concatSequential(sources);
    }

    private static long drainBytes(int records, boolean shortcut) {
        var encoder = NTriplesTermEncoder.withDefaults();
        long emitted = 0;
        for (var record = 0; record < records; record++) {
            var count = byteRecord(termsFor(record), encoder, shortcut).count().block();
            emitted += count == null ? 0 : count;
        }
        return emitted;
    }

    private static long drainStatements(int records, boolean shortcut) {
        long emitted = 0;
        for (var record = 0; record < records; record++) {
            var statements = statementRecord(termsFor(record), shortcut).count().block();
            emitted += statements == null ? 0 : statements;
        }
        return emitted;
    }

    private static Measure cheaper(Measure first, Measure second) {
        return first.allocatedBytes() <= second.allocatedBytes() ? first : second;
    }

    private static Measure dearer(Measure first, Measure second) {
        return first.allocatedBytes() >= second.allocatedBytes() ? first : second;
    }

    private static Measure measure(Supplier<Long> arm) {
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();
        var bytesBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
        var nanosBefore = System.nanoTime();
        var emitted = arm.get();
        var millis = (System.nanoTime() - nanosBefore) / 1_000_000;
        var bytes = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId) - bytesBefore;
        return new Measure(bytes, millis, emitted);
    }

    @Test
    void singleCombinationShortcut_allocatesLessThanFromStreamSource() {
        // Warm up both arms so neither pays first-call class loading nor interpreter time.
        drainBytes(WARM_UP_RECORDS, false);
        drainBytes(WARM_UP_RECORDS, true);
        drainStatements(WARM_UP_RECORDS, false);
        drainStatements(WARM_UP_RECORDS, true);

        // Two rounds with the arm order swapped, so no order-dependent effect is charged to one arm.
        // Assertions use the worst shortcut round against the best fromStream round.
        var bytesFromStreamA = measure(() -> drainBytes(RECORDS, false));
        var bytesShortcutA = measure(() -> drainBytes(RECORDS, true));
        var bytesShortcutB = measure(() -> drainBytes(RECORDS, true));
        var bytesFromStreamB = measure(() -> drainBytes(RECORDS, false));

        var statementsFromStreamA = measure(() -> drainStatements(RECORDS, false));
        var statementsShortcutA = measure(() -> drainStatements(RECORDS, true));
        var statementsShortcutB = measure(() -> drainStatements(RECORDS, true));
        var statementsFromStreamB = measure(() -> drainStatements(RECORDS, false));

        var bytesFromStream = cheaper(bytesFromStreamA, bytesFromStreamB);
        var bytesShortcut = dearer(bytesShortcutA, bytesShortcutB);
        var statementsFromStream = cheaper(statementsFromStreamA, statementsFromStreamB);
        var statementsShortcut = dearer(statementsShortcutA, statementsShortcutB);

        LOG.info("");
        LOG.info("=== cartesian-product source allocation benchmark ({} records x {} POMs) ===", RECORDS, POM_COUNT);
        LOG.info("byte path  (round A / round B, arm order swapped)");
        LOG.info("  fromStream A {} | B {}", bytesFromStreamA.bytesPerRecord(), bytesFromStreamB.bytesPerRecord());
        LOG.info("  shortcut   A {} | B {}", bytesShortcutA.bytesPerRecord(), bytesShortcutB.bytesPerRecord());
        LOG.info("statement path (round A / round B, arm order swapped)");
        LOG.info(
                "  fromStream A {} | B {}",
                statementsFromStreamA.bytesPerRecord(),
                statementsFromStreamB.bytesPerRecord());
        LOG.info(
                "  shortcut   A {} | B {}", statementsShortcutA.bytesPerRecord(), statementsShortcutB.bytesPerRecord());
        LOG.info("reported below: best fromStream round vs worst shortcut round");
        LOG.info("byte path");
        LOG.info("{}", format("fromStream", bytesFromStream));
        LOG.info("{}", format("shortcut  ", bytesShortcut));
        LOG.info(
                "  delta: {} B/record removed ({}%), {}x faster",
                Math.round(bytesFromStream.bytesPerRecord() - bytesShortcut.bytesPerRecord()),
                percentReduction(bytesFromStream, bytesShortcut),
                speedup(bytesFromStream, bytesShortcut));
        LOG.info("statement path");
        LOG.info("{}", format("fromStream", statementsFromStream));
        LOG.info("{}", format("shortcut  ", statementsShortcut));
        LOG.info(
                "  delta: {} B/record removed ({}%), {}x faster",
                Math.round(statementsFromStream.bytesPerRecord() - statementsShortcut.bytesPerRecord()),
                percentReduction(statementsFromStream, statementsShortcut),
                speedup(statementsFromStream, statementsShortcut));

        // An arm that emitted less would allocate less for the wrong reason.
        assertThat(bytesShortcut.emitted())
                .as("both byte arms must emit the same number of chunks")
                .isEqualTo(bytesFromStream.emitted());
        assertThat(statementsShortcut.emitted())
                .as("both statement arms must emit the same number of statements")
                .isEqualTo(statementsFromStream.emitted());

        // Thresholds sit well below the measured saving so these are not noise detectors.
        assertThat(bytesShortcut.allocatedBytes())
                .as("byte-path shortcut must allocate materially less than the fromStream source")
                .isLessThan(bytesFromStream.allocatedBytes() / 2);
        assertThat(statementsShortcut.allocatedBytes())
                .as("statement-path shortcut must allocate materially less than the fromStream source")
                .isLessThan((long) (statementsFromStream.allocatedBytes() * 0.75));
    }

    /** The arms must agree on content, not merely on cost. */
    @Test
    void singleCombinationShortcut_producesIdenticalOutput() {
        var terms = termsFor(42);

        var shortcutEncoder = NTriplesTermEncoder.withDefaults();
        var fromStreamEncoder = NTriplesTermEncoder.withDefaults();

        var shortcutLines =
                byteRecord(terms, shortcutEncoder, true).collectList().block();
        var fromStreamLines =
                byteRecord(terms, fromStreamEncoder, false).collectList().block();

        assertThat(shortcutLines).isNotNull();
        assertThat(fromStreamLines).isNotNull();
        assertThat(shortcutLines.stream().map(String::new).toList())
                .isEqualTo(fromStreamLines.stream().map(String::new).toList());

        var shortcutStatements = statementRecord(terms, true).collectList().block();
        var fromStreamStatements = statementRecord(terms, false).collectList().block();

        assertThat(shortcutStatements).isNotNull();
        assertThat(fromStreamStatements).isNotNull();

        assertThat(statementsOf(shortcutStatements)).isEqualTo(statementsOf(fromStreamStatements));
    }

    private static List<Statement> statementsOf(List<MappingResult<Statement>> results) {
        return results.stream()
                .map(MappedStatement.class::cast)
                .map(MappedStatement::getStatement)
                .toList();
    }

    private static String format(String arm, Measure measure) {
        return "  %s  %,15d B  %,10.1f B/record  %,6d ms  %,d emitted"
                .formatted(
                        arm, measure.allocatedBytes(), measure.bytesPerRecord(), measure.millis(), measure.emitted());
    }

    private static long percentReduction(Measure from, Measure to) {
        return Math.round(100.0 * (from.allocatedBytes() - to.allocatedBytes()) / from.allocatedBytes());
    }

    private static String speedup(Measure from, Measure to) {
        return to.millis() == 0 ? "n/a" : "%.2f".formatted(from.millis() / (double) to.millis());
    }
}
