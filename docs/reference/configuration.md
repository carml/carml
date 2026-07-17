# Configuration

This page summarizes the library `RdfRmlMapper.Builder` options and points to the CLI flags. For full method
signatures, see the [Javadoc](api.md).

## Builder options

```java
RdfRmlMapper mapper = RdfRmlMapper.builder()
    // ... options ...
    .build();
```

### Mappings (one required)

| Method | Description |
|--------|-------------|
| `mapping(Mapping)` | Preferred. Carries triples maps *and* mapping-file paths so `rml:RelativePathSource` resolves correctly. |
| `triplesMaps(Set<TriplesMap>)` | Supply triples maps directly (e.g. from `RmlMappingLoader`). |

### Term generation

| Method | Default | Description |
|--------|---------|-------------|
| `baseIri(String\|IRI)` | `http://example.org/` | Base for relative IRIs in the output. |
| `iriUnicodeNormalization(Form)` | `NFC` | Unicode normalization form for generated IRIs. |
| `iriUpperCasePercentEncoding(boolean)` | `true` | Casing of hex digits in IRI percent-encoding. |
| `valueFactorySupplier(Supplier<ValueFactory>)` | interning factory | Custom RDF4J value factory. |

### Sources & resolvers

| Method | Description |
|--------|-------------|
| `fileResolver(Path)` | Resolve file sources relative to a directory. |
| `classPathResolver(String)` | Resolve classpath sources relative to a base path. |
| `sourceResolver(SourceResolver<?>)` | Add a custom byte-source resolver. |
| `excludeLogicalSourceResolver(String\|Set<String>)` | Opt a classpath-discovered resolver out. |

### Execution semantics

| Method | Default | Description |
|--------|---------|-------------|
| `strictMode(boolean)` | `false` | Fail if a reference never produces a value across all records. |
| `dedupMode(DedupMode)` | `AUTO` | Deduplication strategy — see [Deduplication](../guides/deduplication.md). |
| `limit(long)` | unlimited | Cap the number of generated statements. |
| `allowMultipleSubjectMaps(boolean)` | — | Permit multiple subject maps per triples map. |

### Evaluators, joins & functions

| Method | Description |
|--------|-------------|
| `logicalViewEvaluatorFactory(...)` | Force a specific evaluator instead of automatic selection. |
| `joinExecutorFactory(...)` | Swap the reactive join executor (e.g. a spillable DuckDB join). |
| `addFunctions(Object...)` / `addFunctionClasses(String...)` / `addFunctionDescriptions(...)` / `function(...)` / `functionRegistry(...)` | Register functions — see [Functions](../guides/functions.md). |

### Output routing & observation

| Method | Description |
|--------|-------------|
| `targetRouter(TargetRouter)` | Route output to declared [logical targets](../guides/targets.md). |
| `observer(MappingExecutionObserver)` | Attach an [observer](../guides/observability.md) (composable). |

## Terminal methods

| Method | Returns | Notes |
|--------|---------|-------|
| `map(...)` | `Flux<Statement>` | Streaming; overloads accept `InputStream`, named streams, and a triples-map filter. |
| `mapToModel(...)` | `Model` | Collects and **blocks**. |
| `mapToNTriplesBytes()` / `mapToNQuadsBytes()` | `Flux<byte[]>` | Byte-level streaming for large output. |
| `mapRecord(...)` | `Flux<Statement>` | Map a single in-memory record. |

## CLI flags

The CLI surfaces the scaling controls directly: `--evaluator`, `--spill-to-disk`, `--in-process-db-memory`,
`--reactive-spill-threshold`, `--dedup`, `--metrics`, plus output/prefix options and the `plan` command. See the
[carml-jar README](https://github.com/carml/carml-jar#usage).
