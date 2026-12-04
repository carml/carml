<p align="center">
<img src="https://raw.githubusercontent.com/carml/carml.github.io/master/carml-logo.png" height="100" alt="carml">
</p>

CARML
=====================
**An RML engine that turns JSON, XML and CSV files and relational databases into RDF**

[![Build](https://github.com/carml/carml/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/carml/carml/actions/workflows/build.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.carml/carml)](https://central.sonatype.com/artifact/io.carml/carml)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=io.carml%3Acarml&metric=alert_status)](https://sonarcloud.io/dashboard?id=io.carml%3Acarml)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=io.carml%3Acarml&metric=coverage)](https://sonarcloud.io/dashboard?id=io.carml%3Acarml)

CARML is a Java library that produces RDF from structured data, following an [RML](https://w3id.org/rml/portal)
mapping. It supports the RML modules Core, LV, IO, FNML and CC, and still reads legacy RML and
[R2RML](https://www.w3.org/TR/r2rml/) mappings.

The documentation is at **[carml.github.io/carml](https://carml.github.io/carml/)**. To run mappings from the shell,
use the CLI, [carml-jar](https://github.com/carml/carml-jar).

Quick start
-----------

CARML needs Java 21 or newer. Add the engine and a resolver for each source format you map:

```xml
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-engine</artifactId>
    <version>${carml.version}</version>
</dependency>
<dependency>
    <groupId>io.carml</groupId>
    <artifactId>carml-logical-source-resolver-jsonpath</artifactId>
    <version>${carml.version}</version>
</dependency>
```

Write a mapping:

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

Run it:

```java
Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .build();

Model result = mapper.mapToModel();
```

For large results, `mapper.map()` returns a [Reactor](https://projectreactor.io/) `Flux<Statement>` that you can
consume as a stream.

Modules
-------

Resolvers, evaluators, functions and serializers are found through Java's `ServiceLoader`. Add a module to the
classpath to use it.

| Module | Provides |
|--------|----------|
| `carml-engine` | The mapping engine and `RdfRmlMapper` |
| `carml-logical-source-resolver-jsonpath` | JSON sources |
| `carml-logical-source-resolver-xpath` | XML sources |
| `carml-logical-source-resolver-csv` | CSV sources |
| `carml-logical-view-sql-mysql`, `carml-logical-view-sql-postgresql` | MySQL and PostgreSQL sources, queried directly |
| `carml-logical-view-duckdb` | JSON and CSV files and relational databases, evaluated in an in-process DuckDB database |
| `carml-logical-view-join-duckdb` | Joins that spill to disk, for the default evaluator |
| `carml-converters-jena`, `carml-serializer-jena` | Apache Jena conversion and output |
| `carml-observability-micrometer` | Micrometer metrics |

Where to read more
------------------

| Topic | Page |
|-------|------|
| Source formats and locations | [Data sources](https://carml.github.io/carml/guides/sources/) |
| Fields, joins and annotations | [Logical views](https://carml.github.io/carml/guides/logical-views/) |
| GREL, IDLab and your own functions | [Functions](https://carml.github.io/carml/guides/functions/) |
| Writing to several files | [Logical targets](https://carml.github.io/carml/guides/targets/) |
| Inputs larger than memory | [Large inputs](https://carml.github.io/carml/guides/scaling/) |
| Builder options | [Configuration](https://carml.github.io/carml/reference/configuration/) |
| Test results per RML module | [Conformance](https://carml.github.io/carml/conformance/) |

Questions about RML itself are best asked at [RML questions](https://github.com/kg-construct/rml-questions).

Building
--------

Building CARML needs Java 21 or newer. The repository has a `.sdkmanrc` for SDKMAN users.

```console
mvn clean install
```

The documentation site is in `docs/` and is built with [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/):

```console
pip install -r docs/requirements.txt
mkdocs serve
```

Projects using CARML
--------------------

* [carml-service](https://github.com/zazuko/carml-service/), a project by [Zazuko](https://zazuko.com/) that wraps
  CARML in a web service.
* [barnard59](https://github.com/zazuko/barnard59), a project by [Zazuko](https://zazuko.com/) with a toolkit for
  extract, transform and load (ETL) tasks on Linked Data.
* [DotWebStack](https://github.com/dotwebstack/dotwebstack-framework), a framework for publishing data services. Its
  [RML extension](https://dotwebstack.org/dotwebstack-framework/#/ext/rml) uses CARML to transform data on the fly.

Are you using CARML? Let us know, or open a pull request to add yourself.

About CARML
-----------

CARML was first developed by [Taxonic](http://www.taxonic.com) in cooperation with
[Kadaster](https://www.kadaster.com/). [Skemu](https://skemu.com) now maintains and develops it.

Licensed under the [MIT License](LICENSE.md).
