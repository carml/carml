# Use CARML as a library

## 1. Add dependencies

CARML is published to Maven Central under the `io.carml` group. Add the engine, plus a resolver for each source format
you map. Resolvers register themselves via `ServiceLoader` — there is no wiring code.

```xml
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-engine</artifactId>
    <version>${carml.version}</version>
</dependency>

<!-- one or more source resolvers -->
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-jsonpath</artifactId>
    <version>${carml.version}</version>
</dependency>
```

Available resolvers: `carml-logical-source-resolver-jsonpath` (JSON), `carml-logical-source-resolver-xpath` (XML),
`carml-logical-source-resolver-csv` (CSV). Optional evaluators and interop modules are listed in
[Scaling](../guides/scaling.md) and [Apache Jena interop](../guides/jena.md).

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

## 3. Run the mapping

```java
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;

Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .build();

Model result = mapper.mapToModel();
```

`Mapping.of(...)` records the mapping-file locations, so `rml:RelativePathSource` with `rml:root rml:MappingDirectory`
resolves relative to the mapping file. If you already hold a `Set<TriplesMap>` (e.g. from
`RmlMappingLoader.build().load(...)`), pass it with `.triplesMaps(...)` instead.

## Streaming output

`map()` returns a `Flux<Statement>` you can compose with any reactive operator:

```java
Flux<Statement> statements = mapper.map();
Model result = statements.collect(ModelCollector.toModel()).block();
```

For larger-than-memory N-Triples / N-Quads output, stream bytes straight to a sink:

```java
Flux<byte[]> bytes = mapper.mapToNTriplesBytes();
```

## Common builder options

```java
RdfRmlMapper.builder()
    .mapping(mapping)
    .baseIri("http://example.org/")              // base for relative IRIs (default http://example.org/)
    .iriUnicodeNormalization(Form.NFC)           // default NFC
    .fileResolver(Paths.get("/data"))            // resolve file sources under a directory
    .classPathResolver("data")                   // resolve classpath sources under a base path
    .addFunctions(new MyFunctions())             // register custom RML/FNML functions
    .dedupMode(DedupMode.AUTO)                    // deduplication strategy (default AUTO)
    .strictMode(true)                            // fail on references that never produce a value
    .build();
```

See [Configuration](../reference/configuration.md) for the full list.

!!! tip "Migrating from older CARML"
    `setLogicalSourceResolver(...)` no longer exists. Resolvers, evaluators, functions, and serializers are now
    discovered from the classpath. To exclude an auto-discovered resolver, use `excludeLogicalSourceResolver(...)`.
