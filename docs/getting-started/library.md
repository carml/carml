# Use CARML as a library

## 1. Add dependencies

CARML is published to Maven Central under the `io.carml` group. Add the engine and one resolver per source format you
map.

```xml
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-engine</artifactId>
    <version>${carml.version}</version>
</dependency>

<!-- one resolver per source format -->
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-jsonpath</artifactId>
    <version>${carml.version}</version>
</dependency>
```

| Format | Resolver module |
|--------|-----------------|
| JSON | `carml-logical-source-resolver-jsonpath` |
| XML | `carml-logical-source-resolver-xpath` |
| CSV | `carml-logical-source-resolver-csv` |

Resolvers register themselves through `ServiceLoader`. Databases need an evaluator module instead of a resolver.
See [Evaluators](../concepts/evaluators.md).

## 2. Write a mapping

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

<TriplesMap1> a rml:TriplesMap ;
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a rml:RelativePathSource ;
          rml:root rml:MappingDirectory ;
          rml:path "student.json" ] ;
      rml:referenceFormulation rml:JSONPath ;
      rml:iterator "$.students[*]" ] ;
  rml:subjectMap [ rml:template "http://example.com/{$.Name}" ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [ rml:reference "$.Name" ] ] .
```

## 3. Run it

```java
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import java.nio.file.Paths;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;

Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .build();

Model result = mapper.mapToModel();
```

`Mapping.of(RDFFormat, Path...)` remembers where the mapping file is. That is what lets
`rml:root rml:MappingDirectory` resolve `student.json` next to the mapping. It needs exactly one mapping file. The
`Mapping.of` overloads that take an `InputStream` or a `Model` have no file location, so use a different root with
those.

If you already have a `Set<TriplesMap>`, for example from `RmlMappingLoader.build().load(...)`, pass it with
`.triplesMaps(...)` instead of `.mapping(...)`.

## Streaming the result

`mapToModel()` waits for the mapping to complete and collects every statement into an in-memory RDF4J `Model`, so use
it only for results that fit in memory.

For anything larger, `map()` returns a `Flux<Statement>`:

```java
import org.eclipse.rdf4j.model.util.ModelCollector;

Flux<Statement> statements = mapper.map();
Model result = statements.collect(ModelCollector.toModel()).block();
```

`mapToModel()` has no timeout. To add one, apply it to `map()`:

```java
// fail if the whole mapping takes longer than ten minutes
Model withDeadline = mapper.map().collect(ModelCollector.toModel()).block(Duration.ofMinutes(10));

// fail only when no statement arrives for 30 seconds, for example on a source that hangs
Model withIdleLimit = mapper.map().timeout(Duration.ofSeconds(30)).collect(ModelCollector.toModel()).block();
```

To write N-Triples or N-Quads without building statement objects, use the byte methods:

```java
Flux<byte[]> bytes = mapper.mapToNTriplesBytes();   // or mapToNQuadsBytes()
```

Each `byte[]` is a chunk of about 64 KB, not one line. Set
`byteChunkSize(0)` on the builder if you need one array per line.

## Map one record from memory

Use `mapRecord` when your application has the data in memory and CARML must not read a source. An example is a
service that maps each response to RDF.

```java
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

Set<TriplesMap> triplesMaps = RmlMappingLoader.build().load(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .triplesMaps(triplesMaps)
    .build();

JsonNode beer = new ObjectMapper().readTree("{\"id\": \"b1\", \"name\": \"Pale ale\"}");

Flux<Statement> statements = mapper.mapRecord(beer, JsonNode.class);
```

Build the mapper one time and call `mapRecord` for each record.

CARML uses the record in place of the source. It does not open the source that the mapping names, so the value of
`rml:source` has no effect. The iterator and the references of each triples map apply to the record.

The class of the record depends on the reference formulation:

| Reference formulation | Record class |
|-----------------------|--------------|
| JSONPath | `com.fasterxml.jackson.databind.JsonNode`, or `java.io.InputStream` with JSON text |
| XPath | `java.io.InputStream` with XML text |
| CSV | `de.siegmar.fastcsv.reader.NamedCsvRecord`, which is one row |

These rules apply:

- All triples maps of the mapper must have the same source. If they name more than one source, `mapRecord` stops with
  an error.
- `mapRecord` runs the triples maps that have a logical source. It does not run a triples map on a logical view.
- To run only some triples maps, pass them as the third argument:
  `mapper.mapRecord(beer, JsonNode.class, Set.of(beerMap))`.
- `mapRecordToModel` takes the same arguments and returns a `Model`.

## Builder options

Base IRI, source locations, functions, deduplication and the rest are set on the builder. They are all listed in
[Configuration](../reference/configuration.md).

## Upgrade from CARML 0.4

These parts of the library work as before: `RmlMappingLoader`, `triplesMaps(...)`, `map`, `mapToModel`, `mapRecord`
and `addFunctions(...)`. Mappings in the older vocabularies (`rr:`, the old `rml:` and `ql:`) also work as before.

Make these changes:

| Topic | Change |
|-------|--------|
| Java | CARML 1.0 needs Java 25 or newer. CARML 0.4 needed Java 11. |
| RDF4J | CARML 1.0 uses RDF4J 6.1. If your code uses RDF4J, move it to the same version. |
| `setLogicalSourceResolver(...)` | Remove the call. CARML finds the resolvers on the classpath. To leave one out, call `excludeLogicalSourceResolver("CsvResolver")` with the name of the resolver: `CsvResolver`, `JsonPathResolver` or `XPathResolver`. |
| `childSideJoinStoreProvider(...)`, `parentSideJoinConditionStoreProvider(...)` | Remove the calls. To change how CARML joins, use [`joinExecutorFactory(...)`](../guides/scaling.md#library). |

Some mappings give a different result:

| Mapping | CARML 0.4 | CARML 1.0 |
|---------|-----------|-----------|
| A triples map with more than one subject map | Runs. | Stops with an error. Call `allowMultipleSubjectMaps(true)` to run it. |
| An absolute source path, with `fileResolver(Path)` set | CARML reads the path below the base directory. | CARML reads the absolute path. |
