# Extensions

CARML adds a couple of practical capabilities on top of the RML spec, using the `carml:` namespace
(`http://carml.taxonic.com/carml/`). The ontology lives in
[`carml.ttl`](https://github.com/carml/carml/blob/main/carml.ttl).

## Named input streams

When you want to map an in-memory stream instead of a file, declare a `carml:Stream` source:

```turtle
@prefix rml:   <http://w3id.org/rml/> .
@prefix carml: <http://carml.taxonic.com/carml/> .

:SomeLogicalSource a rml:LogicalSource ;
  rml:source [ a carml:Stream ; carml:streamName "stream-A" ] ;
  rml:referenceFormulation rml:JSONPath ;
  rml:iterator "$" .
```

Supply the streams by name at runtime:

```java
mapper.map(Map.of("stream-A", inputStreamA));
```

For a single unnamed stream, omit `carml:streamName` and use the constant `RmlMapper.DEFAULT_STREAM_NAME`. You can mix
named and unnamed streams in one call. On the CLI, `stdin` is available as the default unnamed stream.

## XML namespaces

Most XPath engines need namespaces registered to resolve qualified names. Declare them on the source with
`carml:declaresNamespace` so they're available in your XPath expressions:

```turtle
@prefix rml:   <http://w3id.org/rml/> .
@prefix carml: <http://carml.taxonic.com/carml/> .

rml:logicalSource [ a rml:LogicalSource ;
  rml:source [
    a carml:Stream ;            # or carml:XmlDocument for a file source
    carml:declaresNamespace [
      carml:namespacePrefix "ex" ;
      carml:namespaceName "http://www.example.com/books/1.0/" ] ] ;
  rml:referenceFormulation rml:XPath ;
  rml:iterator "/ex:bookstore/*" ] .
```

A `carml:XmlDocument` file source can also point at a location with `carml:url`.
