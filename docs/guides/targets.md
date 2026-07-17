# Logical Targets

With RML-IO **Logical Targets** you route generated triples to one or more outputs directly from the mapping — each
with its own serialization, encoding, and compression. This is useful for splitting a single mapping run into multiple
files (for example, one per dataset or graph).

## Declaring a target

A `rml:logicalTarget` attaches to a term map (subject, predicate, object, or graph map). Triples involving that term are
routed to the target:

```turtle
@prefix rml:     <http://w3id.org/rml/> .
@prefix formats: <http://www.w3.org/ns/formats/> .

rml:subjectMap [
  rml:template "http://example.com/{id}" ;
  rml:logicalTarget [
    rml:target [ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "out/people.nt" ] ;
    rml:serialization formats:N-Triples ;
    rml:compression rml:gzip ] ] .
```

| Property | Values |
|----------|--------|
| `rml:target` | a `rml:FilePath` (file target) |
| `rml:serialization` | `formats:N-Triples` (default `formats:N-Quads`), `formats:Turtle`, `formats:TriG`, `formats:N3`, `formats:JSON-LD`, `formats:RDF_XML` |
| `rml:compression` | `rml:gzip`, `rml:zip`, `rml:none` |
| `rml:encoding` | `rml:UTF-8`, `rml:UTF-16` |

!!! warning "File targets only"
    Logical targets currently support **file** targets (`rml:FilePath`). Other target types are not yet supported.

## Executing targets

### From the library

Provide a `TargetRouter` on the builder; it receives routed statements and writes them to the declared targets. The
router is an `AutoCloseable`, so own its lifecycle with try-with-resources:

```java
try (TargetRouter router = /* construct a target router */) {
    RdfRmlMapper mapper = RdfRmlMapper.builder()
        .mapping(mapping)
        .targetRouter(router)
        .build();
    mapper.map().blockLast(); // routed statements are written as a side effect
}
```

`map()` still emits every statement once; target routing is an additional side effect, not a replacement for the output
stream.

### From the CLI

The [CLI](https://github.com/carml/carml-jar) builds a target router automatically when the mapping declares
`rml:logicalTarget` — no extra flags required.
