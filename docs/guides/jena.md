# Apache Jena interop

CARML is built on [RDF4J](https://rdf4j.org/), so by default it produces RDF4J
[`Statement`](https://rdf4j.org/javadoc/latest/org/eclipse/rdf4j/model/Statement.html)s and
[`Model`](https://rdf4j.org/javadoc/latest/org/eclipse/rdf4j/model/Model.html)s. Two modules bridge to
[Apache Jena](https://jena.apache.org/):

| Module | Purpose |
|--------|---------|
| `carml-converters-jena` | Low-level conversion utilities (RDF4J objects → Jena objects) |
| `carml-serializer-jena` | A pluggable Jena RIOT output provider (auto-discovered), built on the converter |

## Converting a stream to Jena

Stream RDF4J statements straight into Jena structures:

```java
import io.carml.converters.jena.JenaConverters;
import io.carml.converters.jena.JenaCollectors;

Flux<Statement> statements = mapper.map();

Dataset jenaDataset = statements.map(JenaConverters::toQuad)
    .collect(JenaCollectors.toDataset());
```

The conversion is a per-statement object bridge with negligible overhead.

## Jena output formats

With `carml-serializer-jena` on the classpath, CARML can serialize using Jena's RIOT writers, giving access to the
output formats [Jena supports](https://jena.apache.org/documentation/io/#formats). The
[CLI](https://github.com/carml/carml-jar) ships a dedicated Jena-output build for exactly this.
