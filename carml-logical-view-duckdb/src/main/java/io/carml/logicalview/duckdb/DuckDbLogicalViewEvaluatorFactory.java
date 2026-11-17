package io.carml.logicalview.duckdb;

import static io.carml.util.LogUtil.log;

import com.google.auto.service.AutoService;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory.MatchScore;
import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.logicalview.EvaluationContext;
import io.carml.logicalview.FileBasePathConfigurable;
import io.carml.logicalview.LogicalViewEvaluatorFactory;
import io.carml.logicalview.MappingConfigurable;
import io.carml.logicalview.MatchedLogicalViewEvaluator;
import io.carml.logicalview.directserialization.DirectSerializationCapability;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.DirectSerializationRequest;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.model.AbstractLogicalSource;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.Mapping;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.duckdb.DuckDBConnection;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * A {@link LogicalViewEvaluatorFactory} that matches {@link LogicalView} instances where all sources
 * in the view tree are DuckDB-compatible. When matched, returns a {@link DuckDbLogicalViewEvaluator}
 * with a strong match score.
 *
 * <p>DuckDB-compatible sources include:
 * <ul>
 *   <li>JSON (JsonPath reference formulation) -- via {@code read_text} + {@code json_extract} + {@code unnest}
 *       for iterators, {@code read_json_auto} for non-iterator sources</li>
 *   <li>CSV -- via {@code read_csv_auto}</li>
 *   <li>SQL databases (RDB, SQL2008Table, SQL2008Query) -- via database scanner extensions</li>
 * </ul>
 *
 * <p>Incompatible sources that cause the factory to decline:
 * <ul>
 *   <li>XPath/XML -- DuckDB has no native XML support</li>
 *   <li>SPARQL endpoints -- not a file or database source</li>
 *   <li>Stream sources (carml:Stream) -- data not available as a seekable file</li>
 *   <li>Unknown reference formulations</li>
 * </ul>
 *
 * <p>The factory walks the entire view tree recursively, including:
 * <ul>
 *   <li>The root view's {@code viewOn} source</li>
 *   <li>Parent views referenced by {@link LogicalViewJoin} (left joins and inner joins)</li>
 * </ul>
 *
 * <p>If any source in the tree is incompatible, the factory returns empty, allowing the
 * {@link io.carml.logicalview.DefaultLogicalViewEvaluatorFactory} (reactive fallback) to handle the
 * view instead.
 *
 * <p><strong>Thread safety:</strong> The factory itself is thread-safe for matching. Each produced
 * {@link DuckDbLogicalViewEvaluator} receives its own duplicated {@link Connection} (via
 * {@link DuckDBConnection#duplicate()}), enabling parallel evaluation of multiple views. The
 * duplicated connections share the same underlying DuckDB database, so regular tables created by
 * the shared {@link DuckDbSourceTableCache} are visible to all evaluators.
 */
@Slf4j
@AutoService(LogicalViewEvaluatorFactory.class)
public class DuckDbLogicalViewEvaluatorFactory
        implements LogicalViewEvaluatorFactory,
                FileBasePathConfigurable,
                MappingConfigurable,
                DirectSerializationCapability,
                AutoCloseable {

    private static final MatchScore STRONG_MATCH =
            MatchScore.builder().strongMatch().build();

    private final Connection connection;

    private final Path databasePath;

    private final Thread shutdownHook;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final DuckDbSourceTableCache sourceTableCache;

    /**
     * -- GETTER --
     *  Returns the database attacher for use by test infrastructure that needs to refresh ATTACHed
     *  databases between test cases.
     */
    @Getter
    private final DuckDbDatabaseAttacher databaseAttacher;

    /**
     * Stream-transcodes large JSON-array source files into NDJSON so DuckDB can iterate them via
     * {@code read_ndjson_objects}. Materialised lazily on first eligible request and torn down with
     * the factory.
     */
    private final JsonNdjsonTranscodeCache ndjsonTranscodeCache;

    /**
     * Path of the directory backing {@link #ndjsonTranscodeCache}. Tracked so the in-memory factory
     * can {@link Files#deleteIfExists(Path) delete} it on close (the factory owns it). On-disk
     * factories share {@code /carml-spill} or {@code <dbPath>/../carml-spill} with DuckDB itself,
     * so they must not delete the directory.
     */
    private final Path ndjsonCacheDir;

    /**
     * {@code true} when this factory created the {@link #ndjsonCacheDir} via
     * {@link Files#createTempDirectory(String, java.nio.file.attribute.FileAttribute...)} and is
     * therefore responsible for deleting it on {@link #close()}. {@code false} when the directory
     * is shared with the DuckDB temp/spill directory (on-disk factories) and must not be deleted.
     */
    private final boolean ownsNdjsonCacheDir;

    private final DuckDbHttpSourceCache httpSourceCache;

    /** Per-factory directory so concurrent factories do not stomp on each other's downloads. */
    private final Path httpCacheDir;

    private final Scheduler scheduler;

    private final boolean ownsScheduler;

    @SuppressWarnings("java:S3077") // Path is immutable, so volatile is sufficient
    private volatile Path fileBasePath;

    /**
     * Active {@link Mapping} reference, supplied by the engine builder via
     * {@link #setMapping(Mapping)}. Threaded into each produced evaluator so DuckDB-side path
     * resolution can honor {@code rml:root rml:MappingDirectory} the same way the reactive file
     * resolver does. {@code null} when no mapping context is bound (e.g. unit tests that exercise
     * the factory directly).
     */
    @SuppressWarnings(
            "java:S3077") // Mapping has only final fields with no mutation methods, so volatile reference suffices
    private volatile Mapping mapping;

    /**
     * Limits the number of concurrent DuckDB query executions to the number of available CPU cores.
     * Each duplicated connection runs a heavy vectorized SQL query; exceeding the core count causes
     * CPU contention that degrades throughput. The semaphore is acquired by evaluators before query
     * execution and released on completion (via {@code doFinally}).
     */
    private final Semaphore concurrencyLimit =
            new Semaphore(Runtime.getRuntime().availableProcessors());

    /**
     * Creates a factory with an in-memory DuckDB connection. Used by {@link java.util.ServiceLoader}
     * for automatic discovery.
     */
    public DuckDbLogicalViewEvaluatorFactory() {
        this(createInMemoryConnection());
    }

    /**
     * Creates a factory with an in-memory DuckDB connection and a custom scheduler for offloading
     * blocking JDBC calls. This enables callers to supply a virtual-thread-based scheduler (e.g. on
     * Java 21+) for more efficient thread utilization.
     *
     * <p>The factory takes ownership of the scheduler and will {@link Scheduler#dispose() dispose}
     * it when {@link #close()} is called.
     *
     * @param scheduler the Reactor {@link Scheduler} for offloading blocking query execution
     */
    public DuckDbLogicalViewEvaluatorFactory(Scheduler scheduler) {
        this(createInMemoryConnection(), scheduler);
    }

    /**
     * Creates a factory with the given DuckDB JDBC connection.
     *
     * @param connection the DuckDB JDBC connection to use for query execution
     */
    public DuckDbLogicalViewEvaluatorFactory(Connection connection) {
        this.connection = connection;
        this.databasePath = null;
        this.shutdownHook = null;
        this.sourceTableCache = new DuckDbSourceTableCache(connection);
        this.databaseAttacher = new DuckDbDatabaseAttacher(connection);
        this.ndjsonCacheDir = createInMemoryNdjsonCacheDir();
        this.ownsNdjsonCacheDir = true;
        this.ndjsonTranscodeCache = new JsonNdjsonTranscodeCache(ndjsonCacheDir);
        this.httpCacheDir = createHttpSourceCacheDir();
        this.httpSourceCache = new DuckDbHttpSourceCache(httpCacheDir);

        this.scheduler = Schedulers.boundedElastic();
        this.ownsScheduler = false;
    }

    /**
     * Creates a factory with the given DuckDB JDBC connection and a custom scheduler for offloading
     * blocking JDBC calls. This enables callers to supply a virtual-thread-based scheduler (e.g. on
     * Java 21+) for more efficient thread utilization.
     *
     * <p>The factory takes ownership of the scheduler and will {@link Scheduler#dispose() dispose}
     * it when {@link #close()} is called.
     *
     * @param connection the DuckDB JDBC connection to use for query execution
     * @param scheduler the Reactor {@link Scheduler} for offloading blocking query execution
     */
    public DuckDbLogicalViewEvaluatorFactory(Connection connection, Scheduler scheduler) {
        this.connection = connection;
        this.databasePath = null;
        this.shutdownHook = null;
        this.sourceTableCache = new DuckDbSourceTableCache(connection);
        this.databaseAttacher = new DuckDbDatabaseAttacher(connection);
        this.ndjsonCacheDir = createInMemoryNdjsonCacheDir();
        this.ownsNdjsonCacheDir = true;
        this.ndjsonTranscodeCache = new JsonNdjsonTranscodeCache(ndjsonCacheDir);
        this.httpCacheDir = createHttpSourceCacheDir();
        this.httpSourceCache = new DuckDbHttpSourceCache(httpCacheDir);

        this.scheduler = scheduler;
        this.ownsScheduler = true;
    }

    /**
     * Creates a factory with the given DuckDB JDBC connection and file base path. Equivalent to
     * creating the factory with the connection and then calling {@link #setFileBasePath(Path)}.
     *
     * @param connection the DuckDB JDBC connection to use for query execution
     * @param fileBasePath the base path for resolving relative file references
     */
    public DuckDbLogicalViewEvaluatorFactory(Connection connection, Path fileBasePath) {
        this(connection);
        this.fileBasePath = fileBasePath;
        applyFileSearchPath(this.connection, fileBasePath);
    }

    /**
     * Creates a factory with the given DuckDB JDBC connection, file base path, and custom scheduler.
     *
     * <p>The factory takes ownership of the scheduler and will {@link Scheduler#dispose() dispose}
     * it when {@link #close()} is called.
     *
     * @param connection the DuckDB JDBC connection to use for query execution
     * @param fileBasePath the base path for resolving relative file references
     * @param scheduler the Reactor {@link Scheduler} for offloading blocking query execution
     */
    public DuckDbLogicalViewEvaluatorFactory(Connection connection, Path fileBasePath, Scheduler scheduler) {
        this(connection, scheduler);
        this.fileBasePath = fileBasePath;
        applyFileSearchPath(this.connection, fileBasePath);
    }

    private DuckDbLogicalViewEvaluatorFactory(
            Connection connection,
            Path databasePath,
            Thread shutdownHook,
            Scheduler scheduler,
            boolean ownsScheduler,
            Path ndjsonCacheDir) {
        this.connection = connection;
        this.databasePath = databasePath;
        this.shutdownHook = shutdownHook;
        this.sourceTableCache = new DuckDbSourceTableCache(connection);
        this.databaseAttacher = new DuckDbDatabaseAttacher(connection);
        this.ndjsonCacheDir = ndjsonCacheDir;
        // On-disk factories share /carml-spill or <dbPath>/../carml-spill with DuckDB itself; the
        // directory is persistent and must not be deleted on close.
        this.ownsNdjsonCacheDir = false;
        this.ndjsonTranscodeCache = new JsonNdjsonTranscodeCache(ndjsonCacheDir);
        this.httpCacheDir = createHttpSourceCacheDir();
        this.httpSourceCache = new DuckDbHttpSourceCache(httpCacheDir);

        this.scheduler = scheduler;
        this.ownsScheduler = ownsScheduler;
    }

    /**
     * Whether the in-process database reads the logical source's file with the compression and
     * encoding it declares. A source it cannot read is declined, so another evaluator takes the view.
     */
    public static boolean readsAsDeclared(LogicalSource logicalSource) {
        var formulation = logicalSource.getReferenceFormulation();
        var gzipReadable = formulation != null
                && DuckDbSourceHandler.forFormulation(formulation.getAsResource())
                        .map(DuckDbSourceHandler::readsGzip)
                        .orElse(false);
        return DuckDbFileSourceUtils.isReadableAsDeclared(logicalSource.getSource(), gzipReadable);
    }

    /**
     * Creates a factory backed by an on-disk DuckDB database in a temporary directory. This enables
     * processing of larger-than-memory datasets by allowing DuckDB to spill to disk.
     *
     * <p>The temporary database files are cleaned up when the factory is {@link #close() closed} or
     * when the JVM shuts down (whichever comes first).
     *
     * @return a new factory with an on-disk DuckDB connection
     */
    public static DuckDbLogicalViewEvaluatorFactory createOnDisk() {
        return createOnDisk(Schedulers.boundedElastic(), false, null);
    }

    /**
     * Creates a factory backed by an on-disk DuckDB database in a temporary directory, using the
     * given scheduler for offloading blocking JDBC calls. This enables callers to supply a
     * virtual-thread-based scheduler (e.g. on Java 21+) for more efficient thread utilization.
     *
     * <p>The factory takes ownership of the scheduler and will {@link Scheduler#dispose() dispose}
     * it when {@link #close()} is called.
     *
     * <p>The temporary database files are cleaned up when the factory is {@link #close() closed} or
     * when the JVM shuts down (whichever comes first).
     *
     * @param scheduler the Reactor {@link Scheduler} for offloading blocking query execution
     * @return a new factory with an on-disk DuckDB connection
     */
    public static DuckDbLogicalViewEvaluatorFactory createOnDisk(Scheduler scheduler) {
        return createOnDisk(scheduler, true, null);
    }

    /**
     * Creates an on-disk factory with a custom scheduler and explicit memory limit.
     *
     * @param scheduler the Reactor {@link Scheduler} for offloading blocking query execution
     * @param memoryLimit explicit DuckDB memory limit (e.g. {@code "4GB"}), or {@code null} for auto-tuning
     * @return a new factory with an on-disk DuckDB connection
     */
    public static DuckDbLogicalViewEvaluatorFactory createOnDisk(Scheduler scheduler, String memoryLimit) {
        return createOnDisk(scheduler, true, memoryLimit);
    }

    private static DuckDbLogicalViewEvaluatorFactory createOnDisk(
            Scheduler scheduler, boolean ownsScheduler, String memoryLimit) {
        try {
            var tempDir = Files.createTempDirectory("carml-duckdb-");
            var dbPath = tempDir.resolve("carml.duckdb");
            LOG.debug("Creating on-disk in-process DB at: {}", dbPath);
            var conn = DriverManager.getConnection("jdbc:duckdb:" + dbPath);

            var spillDir = applyOnDiskSettings(conn, dbPath, memoryLimit);

            var factoryHolder = new DuckDbLogicalViewEvaluatorFactory[1];
            // Lambda required: method reference would capture null (factoryHolder[0] is set after hook creation).
            // Null check guards against the tiny window between addShutdownHook and factoryHolder assignment.
            @SuppressWarnings("java:S1612")
            var hook = new Thread(
                    () -> {
                        if (factoryHolder[0] != null) {
                            factoryHolder[0].close();
                        }
                    },
                    "carml-duckdb-cleanup");
            Runtime.getRuntime().addShutdownHook(hook);

            var ndjsonCacheDir = spillDir != null ? spillDir : dbPath.getParent();
            var factory =
                    new DuckDbLogicalViewEvaluatorFactory(conn, dbPath, hook, scheduler, ownsScheduler, ndjsonCacheDir);
            factoryHolder[0] = factory;
            return factory;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to create on-disk DuckDB connection", e);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create temporary directory for DuckDB database", e);
        }
    }

    /**
     * DuckDB preserves insertion order by default. Its performance guide recommends giving that up
     * when result order does not matter, since it costs both memory and time.
     *
     * <p>The ordinary evaluator needs it. {@code __idx} is {@code ROW_NUMBER() OVER ()} with no
     * {@code ORDER BY} and carries RML-LV {@code #} semantics, {@code --limit} is pushed down as SQL
     * {@code LIMIT}, and gathering joins order by {@code __idx}. Sources are materialized with
     * {@code CREATE TABLE ... AS SELECT}, which is where turning this off loses the order. On a 29 MB
     * CSV every row's {@code __idx} disagreed with the file.
     *
     * <p>Direct serialization is the only caller that may issue it, since its eligibility rules
     * exclude every consumer of row order. The scope is {@code GLOBAL}, so the {@code SET} reaches
     * every connection to the database. That is safe only because direct serialization is whole-run
     * and blocking. It never runs beside evaluation.
     */
    static final String DISABLE_PRESERVE_INSERTION_ORDER = "SET preserve_insertion_order = false";

    /** Validates DuckDB memory limit format (e.g. "4GB", "512MB", "2.5GiB"). */
    private static final Pattern MEMORY_LIMIT_PATTERN =
            Pattern.compile("^\\d+(\\.\\d+)?\\s*(B|KB|KiB|MB|MiB|GB|GiB|TB|TiB)$", Pattern.CASE_INSENSITIVE);

    /**
     * Estimated total memory per DuckDB thread including both buffer-managed and non-buffer-managed
     * allocations (CSV reader ~32MB, vectors, hash table partitions). Used to determine thread count
     * from total available memory.
     */
    private static final long ESTIMATED_MEMORY_PER_THREAD_BYTES = 250L * 1024 * 1024;

    /**
     * Estimated non-buffer-managed memory per thread (vectors, CSV reader buffers, hash table build
     * structures). Subtracted from total budget to derive the buffer pool size.
     */
    private static final long NON_BUFFER_OVERHEAD_PER_THREAD_BYTES = 150L * 1024 * 1024;

    /**
     * Configures DuckDB for on-disk mode with resource-aware tuning.
     *
     * <p>DuckDB's {@code memory_limit} only controls the buffer manager pool — vectors, hash
     * tables, CSV reader buffers, and query results allocate <em>outside</em> the buffer manager.
     * Therefore, thread count is the primary lever for total memory control: each thread
     * independently allocates ~150 MB of non-buffer memory. The tuning formula:
     *
     * <pre>
     *   total_available = system_memory - JVM_heap - 512MB
     *   threads         = max(1, total_available / 250MB)
     *   memory_limit    = total_available - threads * 150MB
     * </pre>
     *
     * <p>When {@code memoryLimitOverride} is specified, only {@code memory_limit} is set to the
     * user's value. Thread count is still auto-tuned based on total available memory.
     *
     * <p>The {@code temp_directory} is set to {@code /carml-spill} if that directory exists
     * (e.g., in Docker), otherwise to a subdirectory next to the database file.
     *
     * @param memoryLimitOverride explicit DuckDB memory limit (e.g. {@code "4GB"}), or {@code null}
     *     to auto-tune based on available system memory
     */
    @SuppressWarnings({
        "java:S2077", // SET commands use validated/computed values, not arbitrary user input
        "java:S3649" // temp_directory is a controlled Path; memoryLimitOverride is regex-validated
    })
    private static Path applyOnDiskSettings(Connection conn, Path databasePath, String memoryLimitOverride) {
        // Validate memoryLimitOverride before interpolating into SQL
        if (memoryLimitOverride != null
                && !memoryLimitOverride.isBlank()
                && !MEMORY_LIMIT_PATTERN.matcher(memoryLimitOverride).matches()) {
            throw new IllegalArgumentException(
                    "Invalid memory limit format: '%s'. Expected: <number><unit> (e.g. '4GB', '512MB')"
                            .formatted(memoryLimitOverride));
        }

        Path tempDir = null;
        try (var stmt = conn.createStatement()) {
            var totalAvailable = resolveAvailableMemory();

            // 1. Set thread count based on total available memory (~250MB per thread)
            var threads = Math.max(1, totalAvailable / ESTIMATED_MEMORY_PER_THREAD_BYTES);
            var availableProcessors = (long) Runtime.getRuntime().availableProcessors();
            threads = Math.min(threads, availableProcessors);
            if (threads < availableProcessors) {
                stmt.execute("SET threads = %d".formatted(threads));
            }
            LOG.debug(
                    "Set in-process DB threads to {} ({}MB available / 250MB per thread)",
                    threads,
                    totalAvailable / (1024 * 1024));

            // 2. Set memory_limit (buffer pool size)
            if (memoryLimitOverride != null && !memoryLimitOverride.isBlank()) {
                stmt.execute("SET memory_limit = '%s'".formatted(memoryLimitOverride));
                LOG.debug("Set in-process DB memory_limit to {} (user-specified)", memoryLimitOverride);
            } else {
                // Buffer pool = total available minus non-buffer overhead per thread
                var bufferPoolBytes =
                        Math.max(50L * 1024 * 1024, totalAvailable - threads * NON_BUFFER_OVERHEAD_PER_THREAD_BYTES);
                stmt.execute("SET memory_limit = '%dB'".formatted(bufferPoolBytes));
                LOG.debug(
                        "Set in-process DB memory_limit to {}MB ({}MB available - {} threads * 150MB non-buffer overhead)",
                        bufferPoolBytes / (1024 * 1024),
                        totalAvailable / (1024 * 1024),
                        threads);
            }

            // 3. Set temp_directory for spilling intermediate query results
            tempDir = Path.of("/carml-spill");
            if (!Files.isDirectory(tempDir)) {
                tempDir = databasePath.resolveSibling("carml-spill");
                Files.createDirectories(tempDir);
            }
            var escapedTempDir = tempDir.toString().replace("'", "''");
            stmt.execute("SET temp_directory = '%s'".formatted(escapedTempDir));
            LOG.debug("Set in-process DB temp_directory to {}", tempDir);
        } catch (SQLException e) {
            LOG.warn("Failed to configure DuckDB on-disk settings: {}", e.getMessage());
        } catch (IOException e) {
            LOG.warn("Failed to create DuckDB temp directory: {}", e.getMessage());
        }
        return tempDir;
    }

    /**
     * Creates a fresh temporary directory under which the in-memory factories store transcoded
     * NDJSON files. Falls back to the JVM temp directory if the OS-specific temp directory cannot
     * be created.
     */
    private static Path createInMemoryNdjsonCacheDir() {
        try {
            return Files.createTempDirectory("carml-ndjson-");
        } catch (IOException e) {
            LOG.warn("Failed to create temp directory for NDJSON cache, using java.io.tmpdir", e);
            return Path.of(System.getProperty("java.io.tmpdir"));
        }
    }

    /**
     * Creates a fresh per-factory temporary directory under which fetched HTTP sources are stored.
     * Each factory gets its own directory so concurrent factories cannot stomp on each other's
     * downloads. Falls back to the JVM temp directory if the OS-specific temp directory cannot be
     * created.
     */
    private static Path createHttpSourceCacheDir() {
        try {
            return Files.createTempDirectory("carml-duckdb-http-");
        } catch (IOException e) {
            LOG.warn("Failed to create temp directory for HTTP source cache, using java.io.tmpdir", e);
            return Path.of(System.getProperty("java.io.tmpdir"));
        }
    }

    /**
     * Resolves total memory available for DuckDB by querying system memory via
     * {@code OperatingSystemMXBean}. Falls back to JVM max heap if the platform-specific
     * MXBean is unavailable (e.g., on non-HotSpot JVMs).
     *
     * <p>Note: {@code Runtime.getRuntime().maxMemory()} returns {@code Long.MAX_VALUE} when the
     * JVM heap is uncapped ({@code -Xmx} not set). The {@code Math.max} floor in the caller
     * handles this by falling back to {@link #ESTIMATED_MEMORY_PER_THREAD_BYTES}.
     */
    private static long resolveAvailableMemory() {
        var jvmMaxHeap = Runtime.getRuntime().maxMemory();
        var overheadBuffer = 512L * 1024 * 1024;

        try {
            var osBean = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            var systemMemory = osBean.getTotalMemorySize();
            return Math.max(ESTIMATED_MEMORY_PER_THREAD_BYTES, systemMemory - jvmMaxHeap - overheadBuffer);
        } catch (ClassCastException e) {
            // Non-HotSpot JVM (e.g., OpenJ9) — fall back to JVM heap as proxy
            LOG.warn("OperatingSystemMXBean not available, using JVM max heap as memory estimate");
            return Math.max(ESTIMATED_MEMORY_PER_THREAD_BYTES, jvmMaxHeap - overheadBuffer);
        }
    }

    /**
     * Returns the path to the on-disk database file, or {@code null} for in-memory mode.
     */
    Path getDatabasePath() {
        return databasePath;
    }

    @Override
    public void setFileBasePath(Path basePath) {
        this.fileBasePath = basePath;
        applyFileSearchPath(connection, basePath);
    }

    @Override
    public void setMapping(Mapping mapping) {
        this.mapping = mapping;
    }

    // SET does not support parameterized queries, so single quotes must be escaped manually.
    private static void applyFileSearchPath(Connection conn, Path basePath) {
        try (var statement = conn.createStatement()) {
            var absolutePath = basePath.toAbsolutePath().toString();
            var escapedPath = absolutePath.replace("'", "''");
            LOG.debug("Setting DuckDB file_search_path to: {}", absolutePath);
            statement.execute("SET file_search_path = '%s'".formatted(escapedPath));
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to set DuckDB file_search_path to: %s".formatted(basePath), e);
        }
    }

    /**
     * Propagates connection-level settings to a duplicated connection.
     * {@code DuckDBConnection.duplicate()} shares the same database but starts with default
     * connection settings. This method copies {@code file_search_path} for resolving relative file
     * references.
     *
     * <p>Catalog and schema propagation (previously done via {@code USE}) is no longer needed:
     * SQL source handlers now produce fully qualified table references via
     * {@link DuckDbDatabaseAttacher}, making the connection's default catalog irrelevant.
     */
    private void propagateConnectionSettings(Connection target) {
        var storedBasePath = fileBasePath;
        if (storedBasePath != null) {
            applyFileSearchPath(target, storedBasePath);
        }
    }

    @Override
    public Optional<MatchedLogicalViewEvaluator> match(LogicalView view) {
        var visited = new HashSet<LogicalView>();
        if (!allSourcesCompatible(view, visited)) {
            LOG.debug("View {} contains incompatible sources for DuckDB evaluator", log(view));
            return Optional.empty();
        }

        // Trial compile the view to detect structural shapes the SQL compiler does not yet support
        // (e.g. function-valued or conditioned join-key expression maps). When the compiler raises
        // UnsupportedOperationException, we decline the match so the reactive evaluator can take
        // over instead of failing the entire run. Compilation is pure and inexpensive relative to
        // query execution, so the double-compile cost is negligible. Other exception types are real
        // bugs and propagate.
        //
        // SourceResolverException is treated like UnsupportedOperationException because URL-resolving
        // sources (e.g. dcat:Distribution) fetch lazily during compile via DuckDbHttpSourceCache; a
        // transient network failure should decline the match (so the reactive evaluator can retry
        // through its own pipeline) rather than fail the run before the user even sees a result.
        //
        // The mapping is threaded through so source handlers can resolve rml:MappingDirectory
        // anchors during compile; without it the trial compile would NPE for any view whose source
        // declares rml:RelativePathSource + rml:root rml:MappingDirectory. The HTTP source cache is
        // threaded through so URL-resolving sources can be fetched during the trial compile —
        // skipping that step would still NPE for any view that needs a URL fetch to resolve a path.
        try {
            DuckDbViewCompiler.compile(view, EvaluationContext.defaults(), null, null, null, mapping, httpSourceCache);
        } catch (UnsupportedOperationException | SourceResolverException e) {
            LOG.debug(
                    "View {} declined by DuckDB evaluator (routing to next evaluator): {}", log(view), e.getMessage());
            return Optional.empty();
        }

        LOG.debug("View {} matched for DuckDB evaluator", log(view));

        // Try to create a per-evaluator duplicated connection so multiple views can be evaluated
        // in parallel. DuckDBConnection.duplicate() creates a new connection that shares the same
        // underlying database, so regular tables (source cache) are visible to all evaluators.
        // If the connection is not a DuckDBConnection (e.g. in tests with mocks), fall back to
        // using the base connection directly (existing single-threaded behavior).
        //
        Connection evalConnection = connection;
        boolean ownsConnection = false;
        if (connection instanceof DuckDBConnection duckDbConnection) {
            try {
                evalConnection = duckDbConnection.duplicate();
                ownsConnection = true;
                propagateConnectionSettings(evalConnection);
            } catch (Exception e) {
                LOG.warn("Failed to duplicate/configure DuckDB connection, falling back to shared connection", e);
                if (ownsConnection) {
                    try {
                        evalConnection.close();
                    } catch (SQLException ex) {
                        LOG.debug("Failed to close leaked duplicated connection", ex);
                    }
                }
                evalConnection = connection;
                ownsConnection = false;
            }
        }

        var evaluator = new DuckDbLogicalViewEvaluator(
                evalConnection,
                ownsConnection,
                sourceTableCache,
                databaseAttacher,
                ndjsonTranscodeCache,
                httpSourceCache,
                concurrencyLimit,
                scheduler,
                mapping);
        return Optional.of(MatchedLogicalViewEvaluator.of(STRONG_MATCH, evaluator));
    }

    /**
     * Runs the whole mapping set inside this factory's database, on the base connection.
     *
     * <p>Safe to take that connection without coordination only because direct serialization runs
     * before any view is matched: the duplicated per-evaluator connections do not exist yet, and if
     * this returns anything but {@code Written} the run proceeds through them as usual.
     */
    @Override
    public DirectSerializationOutcome trySerializeToFile(
            List<DirectSerializationRequest> requests,
            OutputFormat format,
            boolean globalDedupRequired,
            Path outputPath) {
        var incompatible = requests.stream()
                .map(DirectSerializationRequest::effectiveView)
                .filter(view -> !allSourcesCompatible(view, new HashSet<>()))
                .findFirst();
        if (incompatible.isPresent()) {
            // The same question match() asks, asked first for the same reason: a source this database
            // cannot read makes the compile below throw rather than decline.
            return new DirectSerializationOutcome.Refused(
                    "view %s has a source the in-process database cannot read".formatted(log(incompatible.get())));
        }

        var compileContext = new DuckDbCompileContext(
                this::resolveSourceTable, databaseAttacher, ndjsonTranscodeCache, httpSourceCache, mapping);
        return DuckDbViewCompiler.withFileBasePath(
                fileBasePath,
                () -> DuckDbDirectSerialization.trySerializeToFile(
                        connection, compileContext, requests, format, globalDedupRequired, outputPath));
    }

    private String resolveSourceTable(String sourceSql) {
        var tableName = sourceTableCache.getOrCreateTable(sourceSql, connection);
        return tableName == null ? null : sourceTableCache.qualify(tableName);
    }

    /**
     * Closes the factory and its base DuckDB connection. The caller must ensure that all
     * evaluations produced by {@link #match} have completed before calling this method.
     * In-flight evaluators use duplicated connections that close independently, but they
     * reference shared source cache tables that are dropped here.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        detachQuietly();
        closeConnectionQuietly();
        closeNdjsonCacheQuietly();
        closeHttpSourceCacheQuietly();

        if (ownsScheduler) {
            scheduler.dispose();
        }

        if (databasePath != null) {
            deleteDatabaseFiles();
        }

        removeShutdownHookQuietly();
    }

    private void detachQuietly() {
        try {
            databaseAttacher.detachAll();
        } catch (Exception e) {
            LOG.warn("Failed to detach databases during close", e);
        }
    }

    private void closeConnectionQuietly() {
        try {
            if (connection != null && !connection.isClosed()) {
                sourceTableCache.clear(connection);
                connection.close();
            }
        } catch (SQLException e) {
            LOG.warn("Failed to close DuckDB connection", e);
        }
    }

    private void closeNdjsonCacheQuietly() {
        try {
            ndjsonTranscodeCache.close();
        } catch (Exception e) {
            LOG.warn("Failed to close NDJSON transcode cache", e);
        }
        if (ownsNdjsonCacheDir && ndjsonCacheDir != null) {
            try {
                Files.deleteIfExists(ndjsonCacheDir);
            } catch (IOException e) {
                LOG.warn("Failed to delete owned NDJSON cache directory [{}]", ndjsonCacheDir, e);
            }
        }
    }

    private void closeHttpSourceCacheQuietly() {
        try {
            httpSourceCache.close();
        } catch (Exception e) {
            LOG.warn("Failed to close HTTP source cache", e);
        }
        if (httpCacheDir == null) {
            return;
        }
        // Reverse-walk so a stray .part file does not block the dir delete.
        try (var entries = Files.walk(httpCacheDir)) {
            entries.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    LOG.warn("Failed to delete HTTP source cache entry [{}]", path, e);
                }
            });
        } catch (IOException e) {
            LOG.warn("Failed to clean up HTTP source cache directory [{}]", httpCacheDir, e);
        }
    }

    private void removeShutdownHookQuietly() {
        if (shutdownHook == null) {
            return;
        }
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException e) {
            // JVM is already shutting down — hook removal not possible, which is fine
        }
    }

    private void deleteDatabaseFiles() {
        var parentDir = databasePath.getParent();
        try (var entries = Files.walk(parentDir)) {
            entries.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    LOG.warn("Failed to delete DuckDB file: {}", path, e);
                }
            });
        } catch (IOException e) {
            LOG.warn("Failed to clean up temporary DuckDB directory: {}", parentDir, e);
        }
    }

    /**
     * Recursively checks whether all sources in the view tree are DuckDB-compatible. Tracks visited
     * views to avoid infinite recursion in cyclic view graphs.
     */
    private boolean allSourcesCompatible(LogicalView view, Set<LogicalView> visited) {
        if (!visited.add(view)) {
            return true;
        }

        if (!isViewOnCompatible(view.getViewOn(), visited)) {
            return false;
        }

        if (!allJoinParentViewsCompatible(view.getLeftJoins(), visited)) {
            return false;
        }

        return allJoinParentViewsCompatible(view.getInnerJoins(), visited);
    }

    /**
     * Checks whether the {@code viewOn} target is compatible. If it is a {@link LogicalSource}, its
     * reference formulation is checked against the set of compatible formulations. If it is a nested
     * {@link LogicalView}, its entire view tree is checked recursively.
     */
    private boolean isViewOnCompatible(AbstractLogicalSource viewOn, Set<LogicalView> visited) {
        if (viewOn == null) {
            LOG.debug("viewOn is null");
            return false;
        }

        if (viewOn instanceof LogicalSource logicalSource) {
            return isLogicalSourceCompatible(logicalSource);
        }

        if (viewOn instanceof LogicalView nestedView) {
            return allSourcesCompatible(nestedView, visited);
        }

        LOG.debug("Unknown viewOn type: {}", viewOn.getClass().getName());
        return false;
    }

    /**
     * Checks whether a {@link LogicalSource} has a DuckDB-compatible reference formulation and
     * source type. Delegates formulation-specific compatibility checks to
     * {@link DuckDbSourceHandler} implementations.
     */
    private static boolean isLogicalSourceCompatible(LogicalSource logicalSource) {
        var refFormulation = logicalSource.getReferenceFormulation();
        if (refFormulation == null) {
            LOG.debug("LogicalSource has no reference formulation");
            return false;
        }

        var refIri = refFormulation.getAsResource();
        return DuckDbSourceHandler.forFormulation(refIri)
                .map(handler -> handler.isCompatible(logicalSource))
                .orElse(false);
    }

    /**
     * Checks whether all parent views referenced by the given joins are compatible.
     */
    private boolean allJoinParentViewsCompatible(Set<LogicalViewJoin> joins, Set<LogicalView> visited) {
        return joins.stream().allMatch(join -> allSourcesCompatible(join.getParentLogicalView(), visited));
    }

    private static Connection createInMemoryConnection() {
        try {
            return DriverManager.getConnection("jdbc:duckdb:");
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to create in-memory DuckDB connection. Ensure DuckDB JDBC is on the classpath.", e);
        }
    }
}
