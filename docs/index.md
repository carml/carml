![carml](assets/carml-logo.png#only-light){ width="340" }

# CARML

CARML turns JSON, XML and CSV files and relational databases into RDF, following an
[RML](https://w3id.org/rml/portal) mapping. It is a
Java library, and [carml-jar](https://github.com/carml/carml-jar) is a command-line tool that runs the same engine.

<div class="grid cards" markdown>

- :material-rocket-launch: **[Getting started](getting-started/index.md)**

    Add CARML to a project, or run a mapping from the shell.

- :material-sitemap: **[Concepts](concepts/rml.md)**

    How RML works, and how CARML evaluates a mapping.

- :material-book-open-variant: **[Guides](guides/sources.md)**

    Sources, logical views, functions, targets, and large inputs.

- :material-cog: **[Reference](reference/configuration.md)**

    Builder options, CLI options, namespaces, Javadoc.

</div>

## What CARML does

- It implements the RML modules Core, LV, IO, FNML and CC. Mappings written in legacy RML or
  [R2RML](https://www.w3.org/TR/r2rml/) still load. See [Conformance](conformance.md).
- `map()` returns a [Project Reactor](https://projectreactor.io/) `Flux<Statement>`, so statements stream with
  backpressure and the result never has to fit in memory.
- Every mapping is evaluated as a [logical view](concepts/logical-view-pipeline.md). Per view, CARML picks one of three
  [evaluators](concepts/evaluators.md): the reactive evaluator, which streams records, one that sends SQL to MySQL or
  PostgreSQL, and one that runs the view in an in-process [DuckDB](https://duckdb.org/) database.
- Source resolvers, evaluators, functions and serializers are found through Java's `ServiceLoader`. You add a
  capability by adding its module to the classpath.

## Example

A mapping:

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

Running it from Java:

```java
Mapping mapping = Mapping.of(RDFFormat.TURTLE, Paths.get("mapping.ttl"));

RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .build();

Model result = mapper.mapToModel();
```

Or from the shell:

```console
java -jar carml-jar-X.jar map -m mapping.ttl -of ttl
```

New to RML? Read [RML in a nutshell](concepts/rml.md). Questions about the language itself are best asked at
[kg-construct/rml-questions](https://github.com/kg-construct/rml-questions).
