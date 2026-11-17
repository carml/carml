# Apache Jena

CARML is built on [RDF4J](https://rdf4j.org/). `map()` produces RDF4J `Statement`s and `mapToModel()` an RDF4J
`Model`. Two modules connect it to [Apache Jena](https://jena.apache.org/).

| Module | Provides |
|--------|----------|
| `carml-converters-jena` | Converters from RDF4J values and statements to Jena nodes, triples and quads. |
| `carml-serializer-jena` | Jena RIOT writers for [logical targets](targets.md) and for the CLI. |

## Converting statements

```java
import io.carml.util.jena.JenaCollectors;
import io.carml.util.jena.JenaConverters;

Dataset dataset = mapper.map()
    .map(JenaConverters::toQuad)
    .collect(JenaCollectors.toDataset())
    .block();
```

## Writing with Jena

`carml-serializer-jena` registers Jena's RIOT writers as serializers for logical targets. It does not change `map()`
or `mapToModel()`.

The CLI comes in two builds. `carml-jar-jena` writes its output with Jena and `carml-jar-rdf4j` with RDF4J. Run
`map --help` on either to see the output formats it supports.
