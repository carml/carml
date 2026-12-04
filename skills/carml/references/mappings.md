# Writing RML mappings for CARML

Contents: [a complete example](#a-complete-example), [sources](#sources), [term maps](#term-maps),
[joins](#joins-between-triples-maps), [logical views](#logical-views), [functions and conditions](#functions-and-conditions),
[collections](#collections), [logical targets](#logical-targets), [legacy mappings](#legacy-mappings),
[namespaces](#namespaces).

## A complete example

`people.csv` has the columns `id,name,dept,age,homepage` and `depts.csv` has `dept_id,title`.

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix csvw: <http://www.w3.org/ns/csvw#> .
@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
@prefix ex:   <http://example.com/ns#> .

<#People> a rml:TriplesMap ;
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a csvw:Table ; csvw:url "people.csv" ; csvw:null "" ] ;
      rml:referenceFormulation rml:CSV ] ;
  rml:subjectMap [
      rml:template "http://example.com/person/{id}" ;
      rml:class foaf:Person ;
      rml:graph ex:peopleGraph ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [ rml:reference "name" ; rml:language "en" ] ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:age ;
      rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ] ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:homepage ;
      rml:objectMap [ rml:reference "homepage" ; rml:termType rml:IRI ] ] ;
  rml:predicateObjectMap [
      rml:predicate ex:dept ;
      rml:objectMap [
          rml:parentTriplesMap <#Depts> ;
          rml:joinCondition [ rml:child "dept" ; rml:parent "dept_id" ] ] ] .

<#Depts> a rml:TriplesMap ;
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a rml:RelativePathSource ; rml:path "depts.csv" ] ;
      rml:referenceFormulation rml:CSV ] ;
  rml:subjectMap [ rml:template "http://example.com/dept/{dept_id}" ] ;
  rml:predicateObjectMap [
      rml:predicate ex:title ;
      rml:objectMap [ rml:reference "title" ] ] .
```

For the row `1,Alice,10,34,http://alice.example/` this produces, in the graph `ex:peopleGraph`:

```
<http://example.com/person/1> a foaf:Person ;
    foaf:name "Alice"@en ;
    foaf:age "34"^^xsd:integer ;
    foaf:homepage <http://alice.example/> ;
    ex:dept <http://example.com/dept/10> .
```

A row with an empty `age` produces no `foaf:age` triple, because of `csvw:null ""`.

## Sources

A logical source names the data (`rml:source`), the query language (`rml:referenceFormulation`) and, except for CSV,
an iterator.

| Format | `rml:referenceFormulation` | Iterator | References |
|--------|----------------------------|----------|------------|
| JSON | `rml:JSONPath` | JSONPath, e.g. `$.people[*]` | JSONPath relative to the record, e.g. `$.name` |
| XML | `rml:XPath` | XPath, e.g. `/people/person` | XPath relative to the record, e.g. `name`, `@id` |
| CSV | `rml:CSV` | none | column names, case-sensitive |
| SQL | `rml:SQL2008Query` | the SQL query | column names of the result |
| SQL | `rml:SQL2008Table` | the table name | column names |

For a newline-delimited JSON (NDJSON) file with one object on each line, use iterator `$`. Each line is one record.

### Where the data is

| `rml:source` | Reads from |
|--------------|------------|
| `rml:RelativePathSource` with `rml:path` | A file. `rml:root` says what the path is relative to. |
| `dcat:Distribution` | The `dcat:downloadURL`, or else the `dcat:accessURL`. `http`, `https` and `file` URLs. |
| `carml:FileSource` with `carml:url` | A URL, or a file path. |
| `csvw:Table` with `csvw:url` | A CSV file, read with the table's CSVW dialect. |
| `d2rq:Database` | A MySQL or PostgreSQL database. |
| `carml:Stream` | An input stream. Standard input in the CLI. |

`rml:root` values: none or `rml:CurrentWorkingDirectory` for the working directory, `rml:MappingDirectory` for the
directory of the mapping file. `-rsl` in the CLI and `fileResolver(Path)` in the library override it.

### JSON

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "people.json" ] ;
    rml:referenceFormulation rml:JSONPath ;
    rml:iterator "$.people[*]" ] ;
rml:subjectMap [ rml:template "http://example.com/person/{$.id}" ] ;
```

A JSON number or boolean becomes a typed literal (`xsd:integer`, `xsd:double`, `xsd:boolean`) when the object map
gives no datatype. A double is written in canonical form, so `1.5` becomes `"1.5E0"^^xsd:double`. Set `rml:datatype`
yourself when you want another type.

### XML

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "books.xml" ] ;
    rml:referenceFormulation rml:XPath ;
    rml:iterator "/bookstore/book" ] ;
```

XML that uses namespaces needs them declared, or the XPath matches nothing:

```turtle
rml:referenceFormulation [ a rml:XPathReferenceFormulation ;
    rml:namespace [ a rml:Namespace ;
        rml:namespacePrefix "ex" ;
        rml:namespaceURL "http://www.example.com/books/1.0/" ] ] ;
rml:iterator "/ex:bookstore/ex:book" ;
```

### CSV

```turtle
rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a rml:RelativePathSource ; rml:path "cars.csv" ] ;
    rml:referenceFormulation rml:CSV ] ;
```

An empty cell is an empty string. To treat it as missing, add `rml:null` to the source:

```turtle
rml:source [ a rml:RelativePathSource ; rml:path "cars.csv" ; rml:null "" ] ;
```

To read a file with another delimiter, describe it as a `csvw:Table`, which has its own `csvw:null`:

```turtle
rml:source [ a csvw:Table ;
    csvw:url "cars.csv" ;
    csvw:null "" ;
    csvw:dialect [ a csvw:Dialect ; csvw:delimiter ";" ] ] ;
```

### SQL databases

```turtle
@prefix d2rq: <http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#> .

<#Students> a rml:LogicalSource ;
  rml:source <#DB> ;
  rml:referenceFormulation rml:SQL2008Query ;
  rml:iterator "SELECT id, name FROM student" .

<#DB> a d2rq:Database ;
  d2rq:jdbcDSN    "jdbc:postgresql://localhost:5432/db" ;
  d2rq:jdbcDriver "org.postgresql.Driver" ;
  d2rq:username   "postgres" ;
  d2rq:password   "" .
```

Only MySQL and PostgreSQL. Do filtering, casting and string cleanup in the query. It is cheaper than a function and
works in the CLI.

### Compression and encoding

`rml:compression` on a source can be `rml:gzip`, `rml:zip`, `rml:targz` or `rml:tarxz`. From an archive CARML reads
the first entry. `rml:encoding` can be `rml:UTF-8` or `rml:UTF-16`.

## Term maps

A subject, predicate, object or graph comes from a term map, which gets its value in one of four ways:

| Property | Value |
|----------|-------|
| `rml:constant` | A fixed IRI or literal. |
| `rml:reference` | One expression evaluated on the record. |
| `rml:template` | A string with `{reference}` placeholders. |
| `rml:functionExecution` | The result of a function. |

Shortcuts for constants: `rml:subject`, `rml:predicate`, `rml:object`, `rml:graph`. `rml:class` on a subject map adds
an `rdf:type` triple.

What a term map produces by default:

- A subject map, predicate map or graph map produces an IRI.
- An object map with `rml:template` produces an IRI. With `rml:reference` it produces a literal.
- Override with `rml:termType rml:IRI`, `rml:Literal` or `rml:BlankNode`.

Details that matter:

- Values put into an IRI template are percent-encoded. A template such as `http://example.com/{name}` is safe for
  names with spaces.
- An IRI from `rml:reference` with `rml:termType rml:IRI` is used as it is. A relative value is resolved against the
  base IRI, which is `http://example.org/` unless you set `-b` or `baseIri(...)`.
- `rml:language "en"` and `rml:datatype xsd:date` go on a literal object map. CARML does not check that a value fits
  its datatype, except that it must normalize: `"abc"` as `xsd:integer` fails the run.
- A blank node for a nested resource: `rml:template "address-{id}" ; rml:termType rml:BlankNode`. Use the same
  template in the triples map that describes the address.
- To put a literal `{` or `}` in a template, escape it with a backslash, written `\\{` in Turtle.

## Joins between triples maps

`rml:parentTriplesMap` makes the object the subject of another triples map. With an `rml:joinCondition`, `rml:child`
is a reference in this triples map and `rml:parent` one in the other. See the complete example above.

When both triples maps read the same logical source, leave the join condition out. The object is then built from the
same record, with no join at all.

A row without a matching parent produces no triple.

## Logical views

A logical view (`rml:LogicalView`) describes a source as a table with named fields. Use one when:

- the data is nested and you need one row per nested item,
- you join sources and want the joined values as fields, not just as an object IRI,
- several triples maps share the same fields,
- the input is large and has keys you can declare. See `scaling.md`.

```turtle
@prefix rml: <http://w3id.org/rml/> .
@prefix ex:  <http://example.com/ns#> .

<#OrdersSource> a rml:LogicalSource ;
  rml:source [ a rml:RelativePathSource ; rml:path "orders.json" ] ;
  rml:referenceFormulation rml:JSONPath ;
  rml:iterator "$.orders[*]" .

<#OrderLines> a rml:LogicalView ;
  rml:viewOn <#OrdersSource> ;
  rml:field [ a rml:ExpressionField ; rml:fieldName "order" ; rml:reference "$.id" ] ;
  rml:field [ a rml:IterableField ; rml:fieldName "line" ; rml:iterator "$.lines[*]" ;
      rml:field [ a rml:ExpressionField ; rml:fieldName "sku" ; rml:reference "$.sku" ] ;
      rml:field [ a rml:ExpressionField ; rml:fieldName "qty" ; rml:reference "$.qty" ] ] .

<#Lines> a rml:TriplesMap ;
  rml:logicalSource <#OrderLines> ;
  rml:subjectMap [ rml:template "http://example.com/order/{order}/line/{line.sku}" ] ;
  rml:predicateObjectMap [
      rml:predicate ex:order ;
      rml:objectMap [ rml:template "http://example.com/order/{order}" ] ] ;
  rml:predicateObjectMap [
      rml:predicate ex:qty ;
      rml:objectMap [ rml:reference "line.qty" ] ] .
```

- `rml:ExpressionField` is a named value from a reference, a template, a constant or a function.
- `rml:IterableField` is a nested iteration. It produces one row per nested item, and its fields are addressed as
  `line.sku`. An order with no lines produces no row.
- In the triples map, references and templates use field names, not source expressions.

### Joins in a view

```turtle
<#PersonWithDept> a rml:LogicalView ;
  rml:viewOn <#PeopleSource> ;
  rml:field [ a rml:ExpressionField ; rml:fieldName "id" ;   rml:reference "id" ] ;
  rml:field [ a rml:ExpressionField ; rml:fieldName "dept" ; rml:reference "dept" ] ;
  rml:leftJoin [
    rml:parentLogicalView <#DeptView> ;
    rml:joinCondition [ rml:parent "dept_id" ; rml:child "dept" ] ;
    rml:field [ a rml:ExpressionField ; rml:fieldName "deptTitle" ; rml:reference "title" ] ] .
```

`rml:parent` and `rml:child` are field names of the two views, and the reference in the join's `rml:field` is a
field name of the parent view. The triples map can then use `{deptTitle}`. With `rml:leftJoin` a row without a match
keeps its own fields. With `rml:innerJoin` it is dropped.

### Structural annotations

An annotation states a fact about a view's rows. CARML uses it to skip deduplication and to simplify joins.

| Annotation | States |
|------------|--------|
| `rml:PrimaryKeyAnnotation` | The fields identify a row and are never null. |
| `rml:UniqueAnnotation` | No two rows share these field values. |
| `rml:NotNullAnnotation` | The fields are never null. |
| `rml:ForeignKeyAnnotation` | The fields match `rml:targetFields` of a row in `rml:targetView`. |
| `rml:InclusionAnnotation` | Like a foreign key, but the target fields need not be unique. |

```turtle
<#DeptView> rml:structuralAnnotation [
    a rml:PrimaryKeyAnnotation ;
    rml:onFields [ a rml:Field ; rml:fieldName "dept_id" ] ] .
```

CARML does not check an annotation against the data, and acts on it:

- Not-null on the child fields of a left join, plus a foreign key or inclusion annotation that maps them to the
  parent's join fields, makes CARML run the join as an inner join. A row whose key has no match after all is dropped.
  Not-null alone keeps the left join.
- A primary key that is not unique lets duplicates through.

## Functions and conditions

`rml:functionExecution` goes on a term map or an expression field:

```turtle
@prefix grel: <http://users.ugent.be/~bjdmeest/function/grel.ttl#> .

rml:objectMap [
    rml:functionExecution [
        rml:function grel:toUpperCase ;
        rml:input [ rml:parameter grel:valueParam ; rml:inputValueMap [ rml:reference "name" ] ] ] ;
    rml:return grel:stringOut ] ;
```

`rml:inputValueMap` takes a term map. `rml:inputValue` takes a constant. `rml:return` names the function output to
use, and must be one the function declares.

The function needs a Java implementation at run time. CARML always has these five, which is enough for conditions:
`idlab-fn:isNull`, `idlab-fn:isNotNull`, `idlab-fn:equal`, `idlab-fn:notEqual`, `grel:controls_if`. Everything else
is registered from Java. See `library.md`.

`rml:condition` makes a term map produce a value only when the condition holds:

```turtle
@prefix idlab-fn: <https://w3id.org/imec/idlab/function#> .
@prefix grel:     <http://users.ugent.be/~bjdmeest/function/grel.ttl#> .

rml:subjectMap [
  rml:template "http://example.com/{Name}" ;
  rml:condition [
    rml:functionExecution [
      rml:function idlab-fn:equal ;
      rml:input [ rml:parameter grel:valueParam ;  rml:inputValueMap [ rml:reference "Class" ] ] ,
                [ rml:parameter grel:valueParam2 ; rml:inputValue "A" ] ] ] ] .
```

A subject map whose condition fails produces no triples for that record, which makes it a row filter.

## Collections

`rml:gather` collects the values of one or more term maps into an `rdf:List`, or an `rdf:Bag`, `rdf:Seq` or
`rdf:Alt`:

```turtle
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

rml:predicateObjectMap [
    rml:predicate ex:tags ;
    rml:objectMap [
        rml:gather ( [ rml:reference "$.tags[*]" ] ) ;
        rml:gatherAs rdf:List ] ] ;
```

The list is built per row. Keep a gather in a triples map that has no other multi-valued reference, or the list is
produced once per combination.

### Multi-valued references

A reference such as `$.tags[*]` returns several values for one record. CARML makes one row per value, so the triples
map's other statements are written once per value too, and two multi-valued references in one triples map give every
combination. The RDF is the same set of triples, but the output has repeated lines. To avoid them, give the
multi-valued reference a triples map of its own on the same logical source:

```turtle
<#OrderTags> a rml:TriplesMap ;
  rml:logicalSource <#OrdersSource> ;
  rml:subjectMap [ rml:template "http://example.com/order/{$.id}" ] ;
  rml:predicateObjectMap [
      rml:predicate ex:tag ;
      rml:objectMap [ rml:reference "$.tags[*]" ] ] .
```

## Logical targets

`rml:logicalTarget` on a subject, predicate, object or graph map sends every triple that term map takes part in to a
file of its own:

```turtle
@prefix formats: <http://www.w3.org/ns/formats/> .

rml:subjectMap [
  rml:template "http://example.com/{id}" ;
  rml:logicalTarget [
    rml:target [ a rml:FilePath ; rml:root rml:MappingDirectory ; rml:path "out/people.nt" ] ;
    rml:serialization formats:N-Triples ;
    rml:compression rml:gzip ] ] .
```

| Property | Values | When omitted |
|----------|--------|--------------|
| `rml:target` | An `rml:FilePath` | required |
| `rml:serialization` | `formats:N-Triples`, `formats:N-Quads`, `formats:Turtle`, `formats:TriG`, `formats:N3`, `formats:JSON-LD`, `formats:RDF_XML` | `formats:N-Quads` |
| `rml:compression` | `rml:gzip`, `rml:zip`, `rml:none` | no compression |
| `rml:encoding` | `rml:UTF-8`, `rml:UTF-16` | UTF-8 |

Only file targets are supported. The CLI writes them without any option. The library needs a `TargetRouter`. See
`library.md`.

## Legacy mappings

CARML loads R2RML (`rr:`), legacy RML (`http://semweb.mmlab.be/ns/rml#`) with `ql:` reference formulations, and
legacy FNML (`fnml:functionValue`). Leave a working legacy mapping as it is unless asked to migrate it.
`fnml:functionValue` runs in subject, predicate, object and graph maps only. In join conditions and expression fields
use `rml:functionExecution`.

## Namespaces

| Prefix | IRI | Used for |
|--------|-----|----------|
| `rml:` | `http://w3id.org/rml/` | All of current RML |
| `rr:` | `http://www.w3.org/ns/r2rml#` | R2RML, legacy |
| `ql:` | `http://semweb.mmlab.be/ns/ql#` | Legacy reference formulations |
| `fnml:` | `http://semweb.mmlab.be/ns/fnml#` | Legacy FNML |
| `d2rq:` | `http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#` | Database connections |
| `dcat:` | `http://www.w3.org/ns/dcat#` | Distributions as sources |
| `csvw:` | `http://www.w3.org/ns/csvw#` | CSV tables and dialects |
| `formats:` | `http://www.w3.org/ns/formats/` | Serialization formats of targets |
| `carml:` | `http://carml.taxonic.com/carml/` | `carml:Stream`, `carml:FileSource` |
| `fno:` | `https://w3id.org/function/ontology#` | Function declarations |
| `grel:` | `http://users.ugent.be/~bjdmeest/function/grel.ttl#` | GREL functions |
| `idlab-fn:` | `https://w3id.org/imec/idlab/function#` | IDLab functions |
