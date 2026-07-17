# Scaling & spill-to-disk

CARML is built to map datasets larger than memory. Three levers matter: which **evaluator** runs each view, whether
**spill-to-disk** is enabled, and the **deduplication** strategy.

## Evaluators

The engine selects an [evaluator](../concepts/evaluators.md) per view. For large data, the SQL and DuckDB evaluators
push joins and projections down to a query engine, keeping memory bounded; the reactive evaluator streams records with
backpressure. From the CLI, `--evaluator auto|reactive|in-process-db` overrides the choice; the `plan` command
recommends one without running the mapping.

## Spill-to-disk

`--spill-to-disk` (CLI) keeps memory bounded for larger-than-memory workloads, with two distinct mechanisms:

- **In-process DuckDB evaluator** — switches from an in-memory database to an **on-disk** database, with memory and
  thread count auto-tuned to the host. `--in-process-db-memory=<4GB|512MB>` overrides the buffer-pool limit.
- **Reactive evaluator** — routes large joins through a spillable DuckDB hash join. Below
  `--reactive-spill-threshold` (default `50000` parent rows) it uses a fast in-memory probe; above it, the join spills
  to disk.

```console
java -jar carml-jar-X.jar map -m mapping.ttl --spill-to-disk
```

!!! tip "Docker"
    When running in a container, mount a volume at `/carml-spill` so the on-disk database and spill files have room:
    `docker run -v /tmp/carml-spill:/carml-spill carml map --spill-to-disk -m mapping.ttl`.

## Deduplication

Mappings often produce duplicate triples (repeated source rows, or multiple triples maps emitting the same triple).
CARML's deduplication is **annotation-driven by default** — it skips dedup where structural annotations prove the data
is unique. See [Deduplication](deduplication.md) for the modes and how to choose one.

## From the library

The same controls are available on the builder:

```java
RdfRmlMapper.builder()
    .mapping(mapping)
    .dedupMode(DedupMode.AUTO)
    .logicalViewEvaluatorFactory(/* force a specific evaluator */)
    .joinExecutorFactory(/* e.g. a spillable DuckDB join executor */)
    .build();
```

For tuning methodology and benchmarks, prefer measuring on representative hardware — see the project's benchmark
suites.
