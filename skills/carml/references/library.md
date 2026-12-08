# CARML as a Java library

Contents: [dependencies](#dependencies), [run a mapping](#run-a-mapping), [taking the output](#taking-the-output),
[builder options](#builder-options), [input streams](#input-streams), [functions](#functions),
[logical targets](#logical-targets), [evaluators and large inputs](#evaluators-and-large-inputs),
[direct serialization](#direct-serialization), [Jena](#jena), [metrics](#metrics).

The library needs Java 25. All artifacts are in the `io.carml` group and share one version.

## Dependencies

```xml
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-engine</artifactId>
    <version>${carml.version}</version>
</dependency>
<!-- one resolver per source format you map -->
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-jsonpath</artifactId>
    <version>${carml.version}</version>
</dependency>
```

| Need | Module |
|------|--------|
| JSON sources | `carml-logical-source-resolver-jsonpath` |
| XML sources | `carml-logical-source-resolver-xpath` |
| CSV sources | `carml-logical-source-resolver-csv` |
| MySQL, PostgreSQL, sent as SQL to the database | `carml-logical-view-sql-mysql`, `carml-logical-view-sql-postgresql` |
| DuckDB evaluator: large CSV and JSON, joins, SQL sources | `carml-logical-view-duckdb` |
| Spillable joins for the reactive evaluator | `carml-logical-view-join-duckdb` |
| Micrometer metrics | `carml-observability-micrometer` |
| Jena conversion, Jena writers for targets | `carml-converters-jena`, `carml-serializer-jena` |

Modules register themselves through `ServiceLoader`. Adding the dependency is enough. A missing resolver shows up as
a run-time error that no resolver supports the source, so check this table first when that happens.

## Run a mapping

```java
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import java.nio.file.Paths;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;

Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("/path/to/mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .fileResolver(Paths.get("/path/to/data"))   // where relative source paths are resolved
    .build();

Model result = mapper.mapToModel();
```

- `Mapping.of(RDFFormat, Path...)` remembers where the mapping file is, which `rml:root rml:MappingDirectory` needs.
  It needs exactly one file. The overloads that take an `InputStream` or a `Model` have no location.
- `fileResolver(Path)` and `classPathResolver(String)` override `rml:root`. Use `classPathResolver("data")` when the
  sources are resources in the jar.
- If you already have a `Set<TriplesMap>`, for example from `RmlMappingLoader.build().load(...)`, pass it with
  `.triplesMaps(...)` instead.
- A mapper is reusable. Build it once and call `map()` per run.

## Taking the output

| Method | Returns | Use it for |
|--------|---------|------------|
| `map()` | `Flux<Statement>` | Anything large. Streams with backpressure. |
| `mapToModel()` | `Model` | Small results. Blocks, and holds everything in memory. |
| `mapToNTriplesBytes()`, `mapToNQuadsBytes()` | `Flux<byte[]>` | Writing N-Triples or N-Quads fast. Chunks of about 64 KB, not lines. |
| `mapRecord(record, Class)` | `Flux<Statement>` | Mapping one record from memory, such as a `JsonNode`. All triples maps must have the same source. A `Set<TriplesMap>` as the third argument runs only those. |
| `tryMapDirectToFile(Path, OutputFormat)` | `DirectSerializationOutcome` | The fastest file output, when the mapping qualifies. |

`map()` is a Project Reactor `Flux`. Nothing runs until it is subscribed. In blocking code:

```java
import org.eclipse.rdf4j.model.util.ModelCollector;

Model model = mapper.map().collect(ModelCollector.toModel()).block();
```

Writing bytes to a file:

```java
try (OutputStream out = Files.newOutputStream(Paths.get("out.nt"))) {
    mapper.mapToNTriplesBytes()
        .doOnNext(chunk -> {
            try {
                out.write(chunk);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        })
        .blockLast();
}
```

`mapToModel()` has no timeout. To add one, apply it to `map()`:

```java
// fail if the whole mapping takes longer than ten minutes
Model withDeadline = mapper.map().collect(ModelCollector.toModel()).block(Duration.ofMinutes(10));

// fail only when no statement arrives for 30 seconds
Model withIdleLimit = mapper.map().timeout(Duration.ofSeconds(30)).collect(ModelCollector.toModel()).block();
```

Do not call `block()` on a reactive thread, for example inside a WebFlux handler. Return the `Flux` instead.

## Builder options

| Method | Default | Meaning |
|--------|---------|---------|
| `mapping(Mapping)` / `triplesMaps(Set<TriplesMap>)` | one is required | What to run. |
| `baseIri(String)` | `http://example.org/` | The base for relative IRIs. |
| `fileResolver(Path)` | | Resolve file sources against this directory. |
| `classPathResolver(String)` | | Resolve file sources on the classpath, under this path. |
| `excludeLogicalSourceResolver(String)` | | Leave out `CsvResolver`, `JsonPathResolver` or `XPathResolver`. |
| `dedupMode(DedupMode)` | `AUTO` | `AUTO`, `NONE`, `VIEW`, `FULL`. See `scaling.md`. |
| `strictMode(boolean)` | `false` | Fail when a reference never produced a value. Use it in tests. |
| `limit(long)` | none | At most this many rows per view. |
| `allowMultipleSubjectMaps(boolean)` | `false` | Accept a triples map with more than one subject map. |
| `byteChunkSize(int)` | `65536` | Chunk size of the byte methods. `0` gives one array per line. |
| `valueFactorySupplier(Supplier<ValueFactory>)` | interning factory | Pass `ValidatingValueFactory::new` to reject literals that do not fit their datatype. |
| `logicalViewEvaluatorFactory(...)` | classpath discovery | Register an evaluator. Switches discovery off. |
| `joinExecutorFactory(...)` | in-memory join | Replace the reactive join. Switches discovery off. |
| `addFunctionDescriptions(...)`, `function(...)`, `addFunctions(...)`, `functionRegistry(...)` | | See functions below. |
| `targetRouter(TargetRouter)` | | Write to logical targets. |
| `observer(MappingExecutionObserver)` | | Add an observer. Repeatable. |

`DedupMode` is `io.carml.engine.DedupMode`.

## Input streams

A `carml:Stream` source reads an `InputStream` you pass at run time:

```turtle
rml:source [ a carml:Stream ; carml:streamName "stream-A" ] ;
```

```java
mapper.map(Map.of("stream-A", inputStreamA));
```

A `carml:Stream` without a name is the unnamed stream. Pass it with `mapper.map(inputStream)`. `mapToModel` has the
same overloads. Stream sources are read by the reactive evaluator.

## Functions

CARML ships `idlab-fn:isNull`, `idlab-fn:isNotNull`, `idlab-fn:equal`, `idlab-fn:notEqual` and `grel:controls_if`.
Register anything else in one of these ways.

### A lambda, for one or two functions

```java
RdfRmlMapper.builder()
    .mapping(mapping)
    .function("http://example.org/fn#toUpperCase")
        .param("http://example.org/fn#value", String.class)
        .returns("http://example.org/fn#out", String.class)
        .execute(args -> ((String) args.get(Values.iri("http://example.org/fn#value"))).toUpperCase(Locale.ROOT))
    .build();
```

The arguments arrive in a map keyed by parameter IRI (`org.eclipse.rdf4j.model.util.Values.iri`). Use
`returns(outputIri, type)` when the mapping has an `rml:return`, since the IRIs must match. `returns(type)` declares
no output IRI.

### Annotated classes

```java
import io.carml.functions.RmlFunction;
import io.carml.functions.RmlParam;

public class MyFunctions {
  @RmlFunction("http://example.org/fn#toUpperCase")
  public String toUpperCase(@RmlParam("http://example.org/fn#value") String value) {
    return value.toUpperCase(Locale.ROOT);
  }
}
```

```java
RdfRmlMapper.builder().mapping(mapping).addFunctions(new MyFunctions()).build();
```

### An existing library with FnO descriptions

GREL and IDLab ship RDF descriptions. CARML needs two kinds for a function: the declaration (`fno:Function`, with
parameters and outputs) and the binding (`fno:Mapping`) of the IRI to a Java method. Register each file:

```java
RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .addFunctionDescriptions(getClass().getResourceAsStream("/fno/functions_idlab.ttl"), RDFFormat.TURTLE)
    .addFunctionDescriptions(
        getClass().getResourceAsStream("/fno/functions_idlab_classes_java_mapping.ttl"), RDFFormat.TURTLE)
    .build();
```

| Library | Coordinates | Descriptions in the jar |
|---------|-------------|-------------------------|
| IDLab | `be.ugent.idlab.knows:idlab-functions-java` | Declarations in `/fno/functions_idlab.ttl`, bindings in `/fno/functions_idlab_classes_java_mapping.ttl`. Needs Java 21. |
| GREL | `com.github.fnoio:grel-functions-java`, from JitPack | Bindings only, in `/grel_java_mapping.ttl`. |

The GREL jar has no declarations, so `rml:return grel:stringOut` fails until you also register a file that declares
the functions, such as the `functions.ttl` of the RML-FNML test cases
(<https://github.com/kg-construct/rml-fnml/tree/main/test-cases>). For a handful of GREL functions a lambda with the
GREL IRIs is less work.

### A provider

To register functions whenever a jar is on the classpath, implement `io.carml.functions.FunctionProvider` and
annotate it with `@AutoService(FunctionProvider.class)`.

When two registrations use the same function IRI, the later one in this order wins: built-ins, providers, FnO
descriptions, annotated classes, lambdas.

## Logical targets

A mapping with `rml:logicalTarget` needs a `TargetRouter`, built from one `TargetWriter` per target:

```java
import io.carml.engine.target.TargetRouter;
import io.carml.engine.target.TargetWriter;
import io.carml.engine.target.TargetWriterFactory;
import io.carml.model.FilePath;
import io.carml.model.LogicalTarget;

Path mappingFile = Paths.get("/path/to/mapping.ttl");
Mapping mapping = Mapping.of(RDFFormat.TURTLE, mappingFile);

TargetWriterFactory writerFactory = TargetWriterFactory.builder()
    .mappingDirectoryPath(mappingFile.toAbsolutePath().getParent())
    .build();

Map<LogicalTarget, TargetWriter> writers = mapping.getTriplesMaps().stream()
    .flatMap(triplesMap -> triplesMap.getAllLogicalTargets().stream())
    .distinct()
    .collect(Collectors.toMap(target -> target, target -> writerFactory.createFileWriter(
        (FilePath) target.getTarget(),
        target.getSerialization(),
        target.getEncoding(),
        target.getCompression())));

try (TargetRouter router = new TargetRouter(writers, null)) {
    RdfRmlMapper mapper = RdfRmlMapper.builder()
        .mapping(mapping)
        .targetRouter(router)
        .build();

    mapper.map().blockLast();
}
```

- The second constructor argument is a writer for triples that have no target. With `null` the router skips them.
- `map()` still emits every statement. Writing to targets happens on the side.
- Only `map()` and `mapToModel()` write to targets. The byte methods do not.
- The router does not close itself when the mapping completes, hence the try-with-resources. Files are complete only
  after it closes.

## Evaluators and large inputs

By default CARML uses every evaluator on the classpath and picks one per view. Adding `carml-logical-view-duckdb` is
enough to get DuckDB for the views it can run.

Registering an evaluator or a join executor yourself switches classpath discovery off, so register everything you
need. `joinExecutorFactory(...)` adds the reactive evaluator as a fallback, with the mapper's functions. Do not
register `new DefaultLogicalViewEvaluatorFactory()` for that: it has no functions, not even the built-in ones.

```java
import io.carml.logicalview.JoinExecutorFactory;
import io.carml.logicalview.duckdb.DuckDbLogicalViewEvaluatorFactory;

try (var duckDb = new DuckDbLogicalViewEvaluatorFactory()) {
    RdfRmlMapper mapper = RdfRmlMapper.builder()
        .mapping(mapping)
        .logicalViewEvaluatorFactory(duckDb)
        .joinExecutorFactory(JoinExecutorFactory.inMemory())
        .build();
    // run the mapping inside the try block
}
```

The DuckDB factory owns a database connection, so close it when you are done, after the mapping has completed.

For inputs larger than memory, put DuckDB on disk and give the reactive evaluator a spillable join:

```java
import io.carml.logicalview.join.duckdb.DuckDbJoinExecutorFactory;

try (var duckDb = DuckDbLogicalViewEvaluatorFactory.createOnDisk()) {
    RdfRmlMapper mapper = RdfRmlMapper.builder()
        .mapping(mapping)
        .logicalViewEvaluatorFactory(duckDb)
        .joinExecutorFactory(new DuckDbJoinExecutorFactory(50_000, true, spillDirectory))
        .build();
    // run the mapping inside the try block
}
```

The join executor's arguments are the row threshold, whether to spill to a file, and the directory for that file.

Do not put `subscribeOn(scheduler)` on the mapper's output when you use this join executor and read the output on
another thread: the mapping stops and does not finish. Use `subscribeOn(scheduler, false)`, or `publishOn`.

## Direct serialization

The library never takes the direct path by itself. Ask for it and fall back:

```java
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.OutputFormat;

var outcome = mapper.tryMapDirectToFile(Paths.get("out.nt"), OutputFormat.NTRIPLES);

if (!(outcome instanceof DirectSerializationOutcome.Written)) {
    // nothing was written; use mapToNTriplesBytes() instead
}
```

It needs a `DuckDbLogicalViewEvaluatorFactory` among the mapper's evaluators and declines in strict mode. The
conditions on the mapping and the data are in `scaling.md`.

## Jena

CARML produces RDF4J statements. `carml-converters-jena` converts them:

```java
import io.carml.util.jena.JenaCollectors;
import io.carml.util.jena.JenaConverters;

Dataset dataset = mapper.map()
    .map(JenaConverters::toQuad)
    .collect(JenaCollectors.toDataset())
    .block();
```

## Metrics

```java
import io.carml.observability.MetricsObserver;

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .observer(MetricsObserver.create(meterRegistry))
    .build();
```

For your own progress reporting, implement `io.carml.engine.MappingExecutionObserver`. Every method has an empty
default.
