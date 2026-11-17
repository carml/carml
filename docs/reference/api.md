# API (Javadoc)

The Javadoc of each released module is on [javadoc.io](https://javadoc.io), under
`https://javadoc.io/doc/io.carml/<module>`:

| Module | Javadoc |
|--------|---------|
| `carml-engine` | <https://javadoc.io/doc/io.carml/carml-engine> |
| `carml-model` | <https://javadoc.io/doc/io.carml/carml-model> |

## Where to start

- `io.carml.model.Mapping` loads a mapping. `Mapping.of` takes file paths, classpath resources, input streams or
  RDF4J models.
- `io.carml.engine.rdf.RdfRmlMapper` runs it. See [Configuration](configuration.md) for its builder and methods.
