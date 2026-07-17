# Data sources

CARML resolves each `rml:LogicalSource` against a resolver selected by its `rml:referenceFormulation`. Add the matching
module to your classpath and the resolver registers itself.

| Source | `rml:referenceFormulation` | Module |
|--------|----------------------------|--------|
| JSON | `rml:JSONPath` | `carml-logical-source-resolver-jsonpath` |
| XML | `rml:XPath` | `carml-logical-source-resolver-xpath` |
| CSV | `rml:CSV` | `carml-logical-source-resolver-csv` |
| SQL (MySQL, PostgreSQL) | `rml:SQL2008Query` / `rml:SQL2008Table` | `carml-logical-view-sql-mysql` / `-postgresql`, or `carml-logical-view-duckdb` |

!!! note "Legacy `ql:` formulations"
    Legacy reference-formulation IRIs (`ql:JSONPath`, `ql:XPath`, `ql:CSV`) are recognized too, for backward
    compatibility with existing mappings.

## Where a source lives

The `rml:source` of a logical source can point at several access mechanisms:

- **Relative path** — `rml:RelativePathSource` with `rml:path`, resolved against `rml:root rml:MappingDirectory` (next
  to the mapping) or the working directory.
- **HTTP(S)** — a URL source is fetched over HTTP.
- **DCAT distribution** — a `dcat:Distribution` with `dcat:downloadURL` / `dcat:accessURL`.
- **Named stream** — a `carml:Stream` supplied from code; see [Extensions](extensions.md#named-input-streams).

Sources may be `gzip`- or `zip`-compressed (`rml:compression`) and declare an `rml:encoding` (`rml:UTF-8`,
`rml:UTF-16`).

## JSON

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "people.json" ] ;
    rml:referenceFormulation rml:JSONPath ;
    rml:iterator "$.people[*]" ] .
```

## XML

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "books.xml" ] ;
    rml:referenceFormulation rml:XPath ;
    rml:iterator "/bookstore/book" ] .
```

For XML namespaces in XPath expressions, see [Extensions](extensions.md#xml-namespaces).

## CSV

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "cars.csv" ] ;
    rml:referenceFormulation rml:CSV ] .
```

## SQL databases

Declare a connection with a `d2rq:Database` and reference it as the source:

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

How the query executes depends on the chosen [evaluator](../concepts/evaluators.md): the native reactive SQL evaluator
streams results directly from the database, while the DuckDB evaluator `ATTACH`es the database. Both push joins down to
SQL. MySQL and PostgreSQL are supported.
