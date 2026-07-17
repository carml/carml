<p align="center">
<img src="https://raw.githubusercontent.com/carml/carml.github.io/master/carml-logo.png" height="100" alt="carml">
</p>

CARML
=====================
**A reactive RML engine for turning your data into RDF**

[![Build](https://github.com/carml/carml/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/carml/carml/actions/workflows/build.yml)
[![Maven Central](https://maven-badges.herokuapp.com/maven-central/io.carml/carml/badge.svg)](https://maven-badges.herokuapp.com/maven-central/io.carml/carml)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=io.carml%3Acarml&metric=alert_status)](https://sonarcloud.io/dashboard?id=io.carml%3Acarml)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=io.carml%3Acarml&metric=coverage)](https://sonarcloud.io/dashboard?id=io.carml%3Acarml)

Table of Contents
-----------------

- [Introduction](#introduction)
- [Modules at a glance](#modules-at-a-glance)
- [Getting started](#getting-started)
- [Reactive streams](#reactive-streams)
- [Data sources](#data-sources)
- [Logical Views](#logical-views)
- [Functions](#functions)
- [Logical Targets](#logical-targets)
- [Scaling to large data](#scaling-to-large-data)
- [Apache Jena support](#apache-jena-support)
- [Extensions](#extensions)
- [RML conformance](#rml-conformance)
- [Command line interface](#command-line-interface)
- [Documentation](#documentation)
- [Projects using CARML](#projects-using-carml)
- [About CARML](#about-carml)

Introduction
------------
CARML is a Java library that transforms structured data sources into RDF, as declared in an
[RML](https://w3id.org/rml/portal) mapping. It implements the modular [RML specification](https://w3id.org/rml/portal)
— `rml:` = `http://w3id.org/rml/` — and remains backward compatible with legacy RML
(`http://semweb.mmlab.be/ns/rml#`) and [R2RML](https://www.w3.org/TR/r2rml/).

RML generalizes R2RML — a W3C Recommendation for mapping relational databases to RDF — to *any* structured source.
All you need is a way to iterate over and query the source. CARML supports JSON, XML, CSV, and SQL (MySQL,
PostgreSQL), as well as in-process SQL evaluation over JSON and CSV via DuckDB.

CARML is built for both correctness and scale:

- **Reactive & streaming** — pipelines are built on [Project Reactor](https://projectreactor.io/), so mappings stream
  and apply backpressure instead of materializing everything in memory.
- **One unified pipeline** — every mapping is evaluated as a *Logical View*, which lets the engine apply structural
  optimizations (join pushdown, deduplication, view decomposition) uniformly.
- **Pluggable evaluators** — the engine picks the best execution strategy per view: a reactive streaming evaluator, a
  native reactive SQL evaluator, or an in-process DuckDB evaluator — with optional spill-to-disk for
  larger-than-memory workloads.

> If you have questions about RML in general, the best place to ask them is at
> [RML questions](https://github.com/kg-construct/rml-questions).

Modules at a glance
-------------------
CARML is a Maven multi-module project. Resolvers, evaluators, functions, and serializers are discovered at runtime
via Java's `ServiceLoader` — **you select capabilities simply by putting the right modules on the classpath.**

| Module | Responsibility |
|--------|----------------|
| `carml-engine` | The mapping engine: `RdfRmlMapper`, the pipeline, and RDF term generation (core) |
| `carml-model` | RML domain model + vocabularies + `RmlMappingLoader` (core) |
| `carml-logical-view` | The unified Logical View pipeline and the default reactive evaluator (core) |
| `carml-functions` | Function SPI and built-in FNML condition functions (core) |
| `carml-logical-source-resolver-jsonpath` | JSON source resolver (JsonPath) |
| `carml-logical-source-resolver-xpath` | XML source resolver (XPath / Saxon) |
| `carml-logical-source-resolver-csv` | CSV source resolver (FastCSV) |
| `carml-logical-view-duckdb` | In-process DuckDB evaluator (JSON/CSV/SQL, spill-to-disk) |
| `carml-logical-view-sql-mysql` / `-postgresql` | Native reactive SQL evaluators (Vert.x) |
| `carml-converters-jena` / `carml-serializer-jena` | Apache Jena interop and output |
| `carml-observability-micrometer` | Micrometer metrics and Prometheus integration |

Getting started
---------------
CARML is available from Maven Central, and as a ready-to-run CLI: [carml-jar](https://github.com/carml/carml-jar).

### JDK requirements

- **Consuming CARML as a library**: Java 17 or newer. Published artifacts target Java 17 bytecode
  (`maven.compiler.release=17`). Consumers that themselves invoke FNML idlab functions at runtime need Java 21,
  because the upstream `be.ugent.idlab.knows:idlab-functions-java` artifact on Maven Central ships Java 21 bytecode.
- **Building CARML itself**: Java 21 or newer, enforced by the `maven-enforcer-plugin` (`requireJavaVersion [21,)`).
  The repo ships a `.sdkmanrc` for contributors using SDKMAN.

### Dependencies

Add the engine plus a resolver for each source format you need. Resolvers register themselves automatically — there is
no code to wire them up.

```xml
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-engine</artifactId>
    <version>${carml.version}</version>
</dependency>

<!-- Add a resolver for each source format you map -->
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-jsonpath</artifactId>
    <version>${carml.version}</version>
</dependency>
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-xpath</artifactId>
    <version>${carml.version}</version>
</dependency>
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-csv</artifactId>
    <version>${carml.version}</version>
</dependency>
```

Optional add-ons (all auto-discovered):

- `carml-logical-view-duckdb` — in-process DuckDB evaluator (also enables `ATTACH`-based SQL).
- `carml-logical-view-sql-mysql` / `carml-logical-view-sql-postgresql` — native reactive SQL evaluation.
- `carml-converters-jena` / `carml-serializer-jena` — Apache Jena output.
- `carml-observability-micrometer` — execution metrics.

### Map a source to RDF

Given a mapping in RML:

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

<TriplesMap1> a rml:TriplesMap ;
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a rml:RelativePathSource ;
          rml:root rml:MappingDirectory ;
          rml:path "student.json" ] ;
      rml:referenceFormulation rml:JSONPath ;
      rml:iterator "$.students[*]" ] ;
  rml:subjectMap [ rml:template "http://example.com/{$.Name}" ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [ rml:reference "$.Name" ] ] .
```

load it and run the mapping:

```java
Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("path-to-mapping-file"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    //-- optional: --
    // base IRI for relative IRIs in the result (default "http://example.org/")
    .baseIri("http://foo.bar")
    // IRI unicode normalization form (default = NFC)
    .iriUnicodeNormalization(Form.NFKC)
    // resolve file sources relative to a directory
    .fileResolver(Paths.get("/some/dir"))
    // resolve classpath sources relative to a base path
    .classPathResolver("some/path")
    // a custom RDF4J value factory
    .valueFactorySupplier(ValidatingValueFactory::new)
    //---------------
    .build();

Model result = mapper.mapToModel();
```

> **Note**: in earlier versions you registered resolvers manually with `setLogicalSourceResolver(...)`. That method
> has been removed — resolvers (and evaluators, functions and serializers) are now discovered from the classpath via
> `ServiceLoader`. Put the module on the classpath and it just works. To opt a resolver *out*, use
> `excludeLogicalSourceResolver(...)`.

`Mapping.of(...)` carries the mapping-file locations, so sources declared with `rml:RelativePathSource` /
`rml:root rml:MappingDirectory` resolve relative to the mapping. If you already have a `Set<TriplesMap>` (e.g. from
`RmlMappingLoader.build().load(...)`), you can pass it with `.triplesMaps(...)` instead.

Reactive streams
----------------
CARML leverages [Project Reactor](https://projectreactor.io/) for streaming, backpressured, and potentially
non-blocking processing.

`map()` returns a `Flux<Statement>` of RDF4J statements, which you can compose with
[the many reactive operators](https://projectreactor.io/docs/core/release/reference/#flux) available for `Flux`:

```java
Flux<Statement> statements = mapper.map();
// ... compose further ...
Model result = statements.collect(ModelCollector.toModel()).block();
```

`mapToModel()` is the convenience equivalent — it collects the stream into an RDF4J `Model` and blocks until complete.
For larger-than-memory N-Triples / N-Quads output, `mapToNTriplesBytes()` and `mapToNQuadsBytes()` return a
`Flux<byte[]>` you can write straight to a sink without ever building an in-memory model.

Data sources
------------
CARML resolves each `rml:LogicalSource` against a registered resolver, selected by its `rml:referenceFormulation`:

| Source | Reference formulation | Provided by |
|--------|-----------------------|-------------|
| JSON | `rml:JSONPath` | `carml-logical-source-resolver-jsonpath` |
| XML | `rml:XPath` | `carml-logical-source-resolver-xpath` |
| CSV | `rml:CSV` | `carml-logical-source-resolver-csv` |
| SQL (MySQL, PostgreSQL) | `rml:SQL2008Query` / `rml:SQL2008Table` | `carml-logical-view-sql-mysql` / `-postgresql`, or `carml-logical-view-duckdb` |

Sources can be read from the local filesystem, the classpath, **HTTP(S) URLs**, and `dcat:Distribution` descriptions,
optionally `gzip`/`zip`-compressed.

A relational source is declared with a `d2rq:Database` connection:

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix d2rq: <http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#> .

<#Students> a rml:LogicalSource ;
  rml:source <#DB> ;
  rml:referenceFormulation rml:SQL2008Query ;
  rml:query "SELECT name FROM student" .

<#DB> a d2rq:Database ;
  d2rq:jdbcDSN    "jdbc:postgresql://localhost:5432/db" ;
  d2rq:jdbcDriver "org.postgresql.Driver" ;
  d2rq:username   "postgres" ;
  d2rq:password   "" .
```

SQL databases are reached either by the native reactive SQL evaluators (add the matching
`carml-logical-view-sql-*` module) or by the DuckDB evaluator via `ATTACH`.

Logical Views
-------------
A **Logical View** (`rml:LogicalView`, RML-LV) lets you declare named *fields*, nested iteration, and joins once, then
map over the resulting view — instead of repeating reference expressions and reference-object joins across triples
maps. Internally, *every* mapping is evaluated as a Logical View: bare `rml:LogicalSource` mappings are transparently
wrapped, so the same join-pushdown and deduplication optimizations apply to all mappings.

```turtle
@prefix rml: <http://w3id.org/rml/> .

:personView a rml:LogicalView ;
  rml:viewOn :jsonSource ;
  rml:field [ a rml:ExpressionField ; rml:fieldName "name" ; rml:reference "$.name" ] ;
  rml:field [ a rml:IterableField ;   rml:fieldName "item" ; rml:iterator "$.items[*]" ;
      rml:field [ rml:fieldName "type" ; rml:reference "$.type" ] ] .

:personMap a rml:TriplesMap ;
  rml:logicalSource :personView ;
  rml:subjectMap [ rml:template "http://example.org/person/{name}" ] ;
  rml:predicateObjectMap [ rml:predicate :hasItem ; rml:objectMap [ rml:reference "item.type" ] ] .
```

See the [documentation](#documentation) for fields, joins, and view decomposition in depth.

Functions
---------
RML functions ([FNML](https://w3id.org/rml/fnml/spec)) compute term values with custom logic. The idiomatic way is to
add an existing function library (e.g. GREL or IDLab) as a dependency and register its FnO descriptions — no glue code,
since the library's JAR bundles both the implementations and their FnO bindings:

```java
RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .addFunctionDescriptions(MyApp.class.getResourceAsStream("/grel_java_mapping.ttl"), RDFFormat.TURTLE)
    .build();
```

Then call the function from your mapping:

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix grel: <http://users.ugent.be/~bjdmeest/function/grel.ttl#> .

rml:objectMap [
  rml:functionExecution [
    rml:function grel:toUpperCase ;
    rml:input [ rml:parameter grel:valueParam ; rml:inputValueMap [ rml:reference "Name" ] ] ] ;
  rml:return grel:stringOut
] .
```

CARML also ships built-in condition functions (`isNull`, `isNotNull`, `equal`, `notEqual`, `controls_if`) for
`rml:condition`, and offers several other ways to register functions — a `FunctionProvider` ServiceLoader SPI, a fluent
`function(...)` lambda builder, and `@RmlFunction`-annotated classes. See the
[Functions guide](https://carml.github.io/carml/guides/functions/) for all options, ordered by preference.

Logical Targets
---------------
With RML-IO Logical Targets you can route generated triples to one or more outputs directly from the mapping, each with
its own serialization, encoding, and compression:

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

Provide a `TargetRouter` via `RdfRmlMapper.builder().targetRouter(...)` to execute the routing (the
[CLI](https://github.com/carml/carml-jar) wires this up automatically when a mapping declares targets). Logical
targets currently support **file** targets.

Scaling to large data
----------------------
CARML evaluates each Logical View with the best available **evaluator**, chosen automatically per view:

| Evaluator | Module | Used when |
|-----------|--------|-----------|
| Reactive (default) | `carml-logical-view` | universal fallback; streams with backpressure |
| Native reactive SQL | `carml-logical-view-sql-*` | all sources are the same SQL database |
| In-process DuckDB | `carml-logical-view-duckdb` | sources are DuckDB-compatible (JSON/CSV/SQL) |

For larger-than-memory workloads, **spill-to-disk** keeps memory bounded: the DuckDB evaluator switches to an on-disk
database, and the reactive evaluator can route large joins through a spillable DuckDB hash join. **Deduplication** is
annotation-driven by default — structural annotations (primary key, unique, not-null) let the engine skip dedup where
the data is provably unique. These knobs are exposed end-to-end by the
[CLI](https://github.com/carml/carml-jar#usage) (`--evaluator`, `--spill-to-disk`, `--dedup`), and as builder options
(`logicalViewEvaluatorFactory`, `joinExecutorFactory`, `dedupMode`).

Apache Jena support
-------------------
CARML is built on [RDF4J](https://rdf4j.org/), so the default output is a `Flux` of RDF4J
[`Statement`](https://rdf4j.org/javadoc/latest/org/eclipse/rdf4j/model/Statement.html)s, or an RDF4J
[`Model`](https://rdf4j.org/javadoc/latest/org/eclipse/rdf4j/model/Model.html). Two modules bridge to
[Apache Jena](https://jena.apache.org/):

- `carml-converters-jena` — low-level conversion utilities (RDF4J → Jena).
- `carml-serializer-jena` — a pluggable Jena RIOT output provider (auto-discovered).

```java
Flux<Statement> statements = mapper.map();

Dataset jenaDataset = statements.map(JenaConverters::toQuad)
    .collect(JenaCollectors.toDataset());
```

Extensions
----------
CARML adds a couple of practical extensions on top of the RML spec, using the `carml:` namespace
(`http://carml.taxonic.com/carml/`); the ontology lives in [`carml.ttl`](carml.ttl).

### Named input streams

When you want to map an in-memory stream rather than a file, declare a `carml:Stream` source:

```turtle
:SomeLogicalSource
  rml:source [ a carml:Stream ; carml:streamName "stream-A" ] ;
  rml:referenceFormulation rml:JSONPath ;
  rml:iterator "$" .
```

and supply the streams by name:

```java
mapper.map(Map.of("stream-A", inputStreamA));
```

For a single unnamed stream, `carml:streamName` may be omitted and the constant `RmlMapper.DEFAULT_STREAM_NAME` used.

### XML namespaces

For XML sources, declare namespaces so they can be used in XPath expressions, via `carml:declaresNamespace` on a
`carml:Stream` or `carml:XmlDocument` source:

```turtle
rml:source [
  a carml:Stream ;
  carml:declaresNamespace [
    carml:namespacePrefix "ex" ;
    carml:namespaceName "http://www.example.com/books/1.0/" ] ] ;
rml:referenceFormulation rml:XPath ;
rml:iterator "/ex:bookstore/*" .
```

RML conformance
---------------
CARML is tested against the W3C RML test cases (one suite per [RML module](https://w3id.org/rml/portal)). The current
implementation covers:

| RML module | Status |
|------------|--------|
| RML-Core | ✅ |
| RML-LV (Logical Views) | ✅ |
| RML-IO (sources + file targets) | ✅ |
| RML-FNML (functions) | ✅ |
| RML-CC (Collections & Containers) | ✅ |
| RML-star | ❌ not yet supported |

See the [conformance page](https://carml.github.io/carml/conformance/) for details, and the
[RML portal](https://w3id.org/rml/portal) for the specifications.

Command line interface
----------------------
Prefer running mappings from the command line? [**carml-jar**](https://github.com/carml/carml-jar) is the CARML CLI.
It adds a `map` command (with evaluator selection, spill-to-disk, deduplication, prefixes, and metrics), a `plan`
command that recommends an execution strategy for a mapping, and `stdin`/`stdout` piping.

Documentation
-------------
Full documentation — concepts, guides, and reference — lives at **[carml.github.io/carml](https://carml.github.io/carml/)**.

Projects using CARML
--------------------
These projects are using CARML:

* [carml-service](https://github.com/zazuko/carml-service/) — a project by [Zazuko](https://zazuko.com/) that wraps
  CARML in a web service.
* [barnard59](https://github.com/zazuko/barnard59) — a project by [Zazuko](https://zazuko.com/) providing a toolkit to
  automate extract, transform and load (ETL) tasks, focused on Linked Data.
* [DotWebStack](https://github.com/dotwebstack/dotwebstack-framework) — a framework for publishing rich data services,
  whose [RML extension](https://dotwebstack.org/dotwebstack-framework/#/ext/rml) uses CARML to transform data on the fly.

Are you using CARML? Let us know so we can add you to this list — or better yet, open a PR.

About CARML
-----------
CARML was first developed by [Taxonic](http://www.taxonic.com) in cooperation with
[Kadaster](https://www.kadaster.com/), and is now maintained and developed further by [Skemu](https://skemu.com).

Licensed under the [MIT License](LICENSE.md).
