package io.carml.logicalview.sql;

import static io.carml.util.LogUtil.log;

import io.carml.logicalsourceresolver.ResolvedSource;
import io.carml.logicalview.DefaultLogicalViewEvaluator;
import io.carml.logicalview.EvaluationContext;
import io.carml.logicalview.LogicalViewEvaluator;
import io.carml.logicalview.ViewIteration;
import io.carml.model.LogicalView;
import io.carml.model.Source;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.desc.ColumnDescriptor;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jooq.SQLDialect;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Mono;

/**
 * A {@link LogicalViewEvaluator} that compiles a {@link LogicalView} to a SQL query via
 * {@link ReactiveSqlViewCompiler}, executes it directly against the source database via a Vert.x SQL
 * client, and streams the result rows as {@link ViewIteration}s.
 *
 * <p>This evaluator is non-blocking — the Vert.x SQL client speaks the native database wire
 * protocol and returns results via cursor-based streaming with configurable batch size. Each batch
 * of rows is emitted into the reactive pipeline and becomes GC-eligible as soon as downstream
 * processing completes, keeping heap usage proportional to the batch size rather than the total
 * result set.
 *
 * <p>The {@code sourceResolver} parameter from the {@link LogicalViewEvaluator} interface is not
 * used by this evaluator. Queries execute directly against the source database.
 */
@Slf4j
public class ReactiveSqlLogicalViewEvaluator implements LogicalViewEvaluator {

    static final String INDEX_KEY = "#";

    static final int DEFAULT_CURSOR_BATCH_SIZE = 2048;

    private final Pool pool;

    private final SQLDialect dialect;

    private final SqlClientProvider clientProvider;

    private final int cursorBatchSize;

    /** Lazy schema source. The supplied future always resolves (factory folds failures to empty). */
    private final Supplier<Future<DatabaseSchema>> schemaSupplier;

    private final AtomicReference<Future<DatabaseSchema>> schemaFuture = new AtomicReference<>();

    ReactiveSqlLogicalViewEvaluator(
            Pool pool,
            SQLDialect dialect,
            SqlClientProvider clientProvider,
            int cursorBatchSize,
            Supplier<Future<DatabaseSchema>> schemaSupplier) {
        if (cursorBatchSize <= 0) {
            throw new IllegalArgumentException(
                    "cursorBatchSize must be positive, but was: %d".formatted(cursorBatchSize));
        }
        this.pool = pool;
        this.dialect = dialect;
        this.clientProvider = clientProvider;
        this.cursorBatchSize = cursorBatchSize;
        this.schemaSupplier = schemaSupplier;
    }

    private Future<DatabaseSchema> schema() {
        var existing = schemaFuture.get();
        if (existing != null) {
            return existing;
        }
        var fresh = schemaSupplier.get();
        return schemaFuture.compareAndSet(null, fresh) ? fresh : schemaFuture.get();
    }

    @Override
    public Flux<ViewIteration> evaluate(
            LogicalView view, Function<Source, ResolvedSource<?>> sourceResolver, EvaluationContext context) {
        return Flux.defer(() -> {
            var compiledSql = ReactiveSqlViewCompiler.compile(view, context, dialect);
            LOG.debug("Executing reactive SQL query for view {}", log(view));
            return streamQuery(compiledSql, view)
                    .onErrorResume(
                            PrepareFailedException.class,
                            prepareFailed -> retryWithSourceColumns(view, context, compiledSql, prepareFailed))
                    .onErrorMap(e -> new RuntimeException(
                            "Failed to execute reactive SQL query for view [%s]".formatted(view.getResourceName()),
                            e instanceof PrepareFailedException ? e.getCause() : e));
        });
    }

    /**
     * Compiles the view again with the column names of its sources, and runs that query if it
     * differs. The database folds the case of an unquoted identifier, so a reference can differ in
     * case from the column that the source gives. A JDBC result set accepts such a reference.
     */
    private Flux<ViewIteration> retryWithSourceColumns(
            LogicalView view, EvaluationContext context, String failedSql, PrepareFailedException prepareFailed) {
        return Flux.fromIterable(ReactiveSqlViewCompiler.sourceClauses(view, dialect))
                .flatMap(sourceClause -> sourceColumns(sourceClause).map(columns -> Map.entry(sourceClause, columns)))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .map(columnsPerSource -> ReactiveSqlViewCompiler.compile(
                        view, context, dialect, sourceClause -> columnsPerSource.getOrDefault(sourceClause, List.of())))
                .onErrorResume(e -> Mono.empty())
                .filter(sql -> !sql.equals(failedSql))
                .switchIfEmpty(Mono.error(prepareFailed))
                .flatMapMany(sql -> streamQuery(sql, view));
    }

    @SuppressWarnings("java:S2077") // The source clause is rendered by jOOQ from the mapping definition
    private Mono<List<String>> sourceColumns(String sourceClause) {
        return Mono.fromCompletionStage(() -> pool.query("select * from %s where 1 = 0".formatted(sourceClause))
                        .execute()
                        .toCompletionStage())
                .map(RowSet::columnsNames);
    }

    @SuppressWarnings("java:S2077") // SQL is generated by jOOQ from the mapping definition, not from user input
    private Flux<ViewIteration> streamQuery(String sql, LogicalView view) {
        var referenceableKeys = DefaultLogicalViewEvaluator.collectReferenceableKeys(view);
        var lowerToOriginal = buildCaseNormalizationMap(referenceableKeys);

        return Flux.<ViewIteration>create(sink -> schema().onSuccess(schema -> pool.getConnection()
                        .onSuccess(
                                conn -> prepareAndStream(conn, sql, sink, lowerToOriginal, referenceableKeys, schema))
                        .onFailure(sink::error))
                .onFailure(sink::error));
    }

    @SuppressWarnings("java:S1612") // () -> conn.close() cannot be a method reference due to ambiguous signature
    private void prepareAndStream(
            SqlConnection conn,
            String sql,
            FluxSink<ViewIteration> sink,
            Map<String, String> lowerToOriginal,
            Set<String> referenceableKeys,
            DatabaseSchema schema) {
        // PostgreSQL requires cursors to run inside a transaction (portals are transaction-scoped).
        // Begin a transaction before preparing the cursor; it is committed/rolled back on close.
        conn.begin()
                .onSuccess(tx -> conn.prepare(sql)
                        .onSuccess(prepared -> {
                            var cursor = prepared.cursor();
                            sink.onDispose(() -> closeCursorAndConnection(cursor, tx, conn));
                            fetchNextBatch(cursor, sink, lowerToOriginal, referenceableKeys, null, schema);
                        })
                        .onFailure(err -> tx.rollback()
                                .eventually(() -> conn.close())
                                .onComplete(vd -> sink.error(new PrepareFailedException(err)))))
                .onFailure(err -> {
                    conn.close();
                    sink.error(err);
                });
    }

    private void fetchNextBatch(
            Cursor cursor,
            FluxSink<ViewIteration> sink,
            Map<String, String> lowerToOriginal,
            Set<String> referenceableKeys,
            ColumnMetadata columnMeta,
            DatabaseSchema schema) {
        if (sink.isCancelled()) {
            return;
        }

        cursor.read(cursorBatchSize)
                .onSuccess(rowSet -> {
                    var meta = columnMeta;
                    if (meta == null) {
                        meta = resolveColumnMetadata(
                                rowSet.columnsNames(), rowSet.columnDescriptors(), lowerToOriginal, schema);
                    }

                    emitRows(rowSet, sink, lowerToOriginal, referenceableKeys, meta);

                    if (!cursor.hasMore() || sink.isCancelled()) {
                        sink.complete();
                    } else {
                        fetchNextBatch(cursor, sink, lowerToOriginal, referenceableKeys, meta, schema);
                    }
                })
                .onFailure(sink::error);
    }

    private void emitRows(
            RowSet<Row> rowSet,
            FluxSink<ViewIteration> sink,
            Map<String, String> lowerToOriginal,
            Set<String> referenceableKeys,
            ColumnMetadata columnMeta) {
        var columnNames = rowSet.columnsNames();
        for (var row : rowSet) {
            if (sink.isCancelled()) {
                return;
            }
            sink.next(mapRow(row, columnNames, lowerToOriginal, referenceableKeys, columnMeta));
        }
    }

    private ViewIteration mapRow(
            Row row,
            List<String> columnNames,
            Map<String, String> lowerToOriginal,
            Set<String> referenceableKeys,
            ColumnMetadata columnMeta) {
        var values = new LinkedHashMap<String, Object>();
        var naturalDatatypes = new LinkedHashMap<>(columnMeta.typeMap);
        naturalDatatypes.put(INDEX_KEY, XSD.INTEGER);

        var zeroBasedIndex = 0;
        for (var colName : columnNames) {
            if (ReactiveSqlViewCompiler.INDEX_COLUMN.equals(colName)) {
                zeroBasedIndex = readZeroBasedIndex(row, colName);
                continue;
            }

            var normalizedName = lowerToOriginal.getOrDefault(colName.toLowerCase(Locale.ROOT), colName);
            var value = row.getValue(colName);
            values.put(normalizedName, coerceValue(value, normalizedName, columnMeta));
        }

        values.put(INDEX_KEY, zeroBasedIndex);
        return new ReactiveSqlViewIteration(zeroBasedIndex, values, naturalDatatypes, referenceableKeys);
    }

    static Object coerceValue(Object value, String normalizedName, ColumnMetadata columnMeta) {
        if (value instanceof Number numValue && columnMeta.booleanColumns.contains(normalizedName)) {
            return numValue.intValue() != 0;
        }
        // Vert.x reactive SQL clients return BINARY/VARBINARY/BLOB/BYTEA columns as Buffer.
        // Unwrap to byte[] so the engine's hex-encoding path (CanonicalRdfLexicalForm) applies
        // when the column's natural datatype is xsd:hexBinary.
        if (value instanceof Buffer buffer) {
            return buffer.getBytes();
        }
        return value;
    }

    private ColumnMetadata resolveColumnMetadata(
            List<String> columnNames,
            List<ColumnDescriptor> columnDescriptors,
            Map<String, String> lowerToOriginal,
            DatabaseSchema schema) {
        var typeMap = new LinkedHashMap<String, IRI>();
        var booleanColumns = new HashSet<String>();

        for (int i = 0; i < columnNames.size(); i++) {
            resolveColumn(
                    columnNames.get(i), columnDescriptors.get(i), lowerToOriginal, schema, typeMap, booleanColumns);
        }

        return new ColumnMetadata(typeMap, booleanColumns);
    }

    private void resolveColumn(
            String colName,
            ColumnDescriptor descriptor,
            Map<String, String> lowerToOriginal,
            DatabaseSchema schema,
            Map<String, IRI> typeMap,
            Set<String> booleanColumns) {
        if (ReactiveSqlViewCompiler.INDEX_COLUMN.equals(colName)) {
            return;
        }

        var normalizedName = lowerToOriginal.getOrDefault(colName.toLowerCase(Locale.ROOT), colName);

        clientProvider
                .mapNaturalDatatype(descriptor.jdbcType(), descriptor.typeName(), normalizedName, schema)
                .ifPresent(dt -> {
                    typeMap.put(normalizedName, dt);
                    if (XSD.BOOLEAN.equals(dt)) {
                        booleanColumns.add(normalizedName);
                    }
                });
    }

    /**
     * Closes cursor, rolls back the transaction, and returns the connection to the pool. Operations
     * are chained as Vert.x Futures to ensure proper ordering: cursor closes before rollback,
     * rollback completes before connection close. Uses rollback (not commit) since the stream was
     * disposed/canceled. The read-only SELECT has no side effects to preserve.
     */
    private static void closeCursorAndConnection(Cursor cursor, Transaction tx, SqlConnection conn) {
        var cursorClose = (cursor != null && !cursor.isClosed()) ? cursor.close() : Future.<Void>succeededFuture();
        cursorClose
                .compose(v -> tx != null ? tx.rollback() : Future.succeededFuture())
                .eventually(() -> conn != null ? conn.close() : Future.succeededFuture());
    }

    record ColumnMetadata(Map<String, IRI> typeMap, Set<String> booleanColumns) {}

    /** The database rejected the query before it gave a row, so a different query can still run. */
    private static final class PrepareFailedException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        PrepareFailedException(Throwable cause) {
            super(cause);
        }
    }

    private static int readZeroBasedIndex(Row row, String colName) {
        var rawIndex = row.getInteger(colName);
        return rawIndex != null && rawIndex > 0 ? rawIndex - 1 : 0;
    }

    private static Map<String, String> buildCaseNormalizationMap(Set<String> referenceableKeys) {
        var lowerToOriginal = new HashMap<String, String>(referenceableKeys.size());
        for (var key : referenceableKeys) {
            lowerToOriginal.putIfAbsent(key.toLowerCase(Locale.ROOT), key);
        }
        return lowerToOriginal;
    }
}
