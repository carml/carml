# API reference (Javadoc)

CARML's Java API is documented with Javadoc, published per release to **[javadoc.io](https://javadoc.io)** from the
Maven Central artifacts.

| Module | Javadoc |
|--------|---------|
| `carml-engine` | <https://javadoc.io/doc/io.carml/carml-engine> |
| `carml-model` | <https://javadoc.io/doc/io.carml/carml-model> |
| `carml-logical-view` | <https://javadoc.io/doc/io.carml/carml-logical-view> |
| `carml-functions` | <https://javadoc.io/doc/io.carml/carml-functions> |

Browse all CARML artifacts at <https://javadoc.io/doc/io.carml>.

## Entry points

The two types you start from:

- **`io.carml.model.Mapping`** — load a mapping with `Mapping.of(RDFFormat, Path...)` (and other overloads for
  classpath resources, input streams, and RDF4J models).
- **`io.carml.engine.rdf.RdfRmlMapper`** — build a mapper with `RdfRmlMapper.builder()` and run it with `map()` /
  `mapToModel()`. See [Configuration](configuration.md).
