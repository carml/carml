# CARML

**A reactive RML engine for turning structured data into RDF.**

CARML transforms JSON, XML, CSV, and SQL sources into RDF, as declared in an [RML](https://w3id.org/rml/portal) mapping. It
implements the modular [RML specification](https://w3id.org/rml/portal) and stays backward compatible with legacy RML and
[R2RML](https://www.w3.org/TR/r2rml/).

<div class="grid cards" markdown>

- :material-rocket-launch: **[Getting started](getting-started/index.md)**
  Add CARML to your project and run your first mapping in minutes.

- :material-sitemap: **[Concepts](concepts/logical-view-pipeline.md)**
  Understand the unified LogicalView pipeline and how evaluators are chosen.

- :material-book-open-variant: **[Guides](guides/sources.md)**
  Map every source type, call functions, route to targets, and scale up.

- :material-cog: **[Reference](reference/configuration.md)**
  Configuration options, vocabularies, and the Javadoc API.

</div>

## Why CARML

- **Reactive & streaming** — pipelines are built on [Project Reactor](https://projectreactor.io/), so mappings stream
  with backpressure instead of materializing everything in memory.
- **One unified pipeline** — every mapping is evaluated as a *Logical View*, so structural optimizations (join
  pushdown, deduplication, view decomposition) apply to *all* mappings, not just explicit views.
- **Pluggable evaluators** — the engine selects the best execution strategy per view: a reactive streaming evaluator, a
  native reactive SQL evaluator, or an in-process [DuckDB](https://duckdb.org/) evaluator — with optional
  spill-to-disk for larger-than-memory workloads.
- **Standards-tracking** — covers RML-Core, RML-LV, RML-IO, RML-FNML, and RML-CC. See [Conformance](conformance.md).
- **Classpath-driven** — resolvers, evaluators, functions, and serializers are discovered via Java's `ServiceLoader`.
  You choose capabilities by adding modules, not by writing wiring code.

## A 30-second taste

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

<TriplesMap1> a rml:TriplesMap ;
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a rml:RelativePathSource ; rml:path "student.json" ] ;
      rml:referenceFormulation rml:JSONPath ;
      rml:iterator "$.students[*]" ] ;
  rml:subjectMap [ rml:template "http://example.com/{$.Name}" ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [ rml:reference "$.Name" ] ] .
```

```java
Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .build();

Model result = mapper.mapToModel();
```

## Library or CLI?

CARML is both a **Java library** (embed it in your application) and a **command-line tool**
([carml-jar](https://github.com/carml/carml-jar)) for running mappings from the shell. The CLI is a thin front end
over the same engine — everything on this site applies to both. See [Getting started](getting-started/index.md).

!!! question "New to RML?"
    Start with [RML in a nutshell](concepts/rml.md). For questions about the RML language itself, the
    [kg-construct/rml-questions](https://github.com/kg-construct/rml-questions) repository is the place to ask.
