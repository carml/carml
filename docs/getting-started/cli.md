# Use CARML from the CLI

[**carml-jar**](https://github.com/carml/carml-jar) is the command-line interface for CARML. It runs mappings from the
shell and exposes the engine's scaling features (evaluator selection, spill-to-disk, deduplication) as flags. It ships
in two flavors — one that serializes RDF with [RDF4J](https://rdf4j.org/) and one with [Apache Jena](https://jena.apache.org/).

Requires Java 21+.

## Run a mapping

```console
java -jar carml-jar-X.jar map -m rml/mapping.ttl -rsl input -of ttl -o output.ttl
```

- `-m` — mapping file(s) or directory
- `-rsl` — relative source location (where to find the sources referenced by the mapping)
- `-of` — output format (e.g. `ttl`, `nt`, `nq`)
- `-o` — output path (omit to write to stdout)

## Pipe via stdin/stdout

```console
cat data.json | java -jar carml-jar-X.jar map -m rml/mapping.ttl
```

`stdin` is available as the default unnamed [named stream](../guides/extensions.md#named-input-streams).

## Plan before you run

The `plan` command analyzes a mapping and recommends an execution strategy (which evaluator per TriplesMap, and whether
`--spill-to-disk` is warranted) without executing it:

```console
java -jar carml-jar-X.jar plan -m mapping.ttl --source-iterations data.csv=12950390
```

## Scaling & monitoring flags

`--evaluator`, `--spill-to-disk`, `--dedup`, and `--metrics` map directly onto the engine features described in
[Scaling](../guides/scaling.md), [Deduplication](../guides/deduplication.md), and
[Observability](../guides/observability.md).

For the complete option reference and the monitoring stack, see the
[carml-jar README](https://github.com/carml/carml-jar#usage).
