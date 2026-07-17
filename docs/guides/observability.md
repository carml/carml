# Observability

CARML can report execution metrics — statement counts, iteration counts, durations — through
[Micrometer](https://micrometer.io/), so you can watch a mapping run in real time and capture totals on completion.

## Library

Add `carml-observability-micrometer` and register a `MetricsObserver` (backed by any Micrometer `MeterRegistry`) on the
builder:

```java
MeterRegistry registry = /* your Micrometer registry */;

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .observer(MetricsObserver.create(registry))
    .build();
```

Observation is built on the engine's `MappingExecutionObserver` SPI — implement it yourself for custom logging,
tracing, or progress reporting, and compose multiple observers.

## CLI & the monitoring stack

The [CLI](https://github.com/carml/carml-jar) exposes metrics with `--metrics`:

```console
java -jar carml-jar-X.jar map -m mapping.ttl --metrics
```

This starts a Prometheus scrape endpoint (port `9092`) for live time-series and pushes final metrics to a Pushgateway
(default `localhost:9091`) on completion. A ready-made Prometheus + Grafana stack ships under `docker/`; see the
[carml-jar README](https://github.com/carml/carml-jar#monitoring).

## Published metrics

| Metric | Type |
|--------|------|
| `carml.statements.generated` / `carml.statements.total` | Counter |
| `carml.iterations.processed` | Counter |
| `carml.view.evaluation.duration` / `carml.mapping.duration` | Timer |
| `carml.mapping.statements` / `carml.view.evaluation.iterations` | Distribution |
| `carml.mappings.active` | Gauge |
| `carml.errors` | Counter |

See the [carml-jar README](https://github.com/carml/carml-jar#published-metrics) for the full table and tags.
