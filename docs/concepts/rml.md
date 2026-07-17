# RML in a nutshell

[RML](https://w3id.org/rml/portal) (the RDF Mapping Language) is a declarative language for describing how structured data becomes
RDF. It generalizes [R2RML](https://www.w3.org/TR/r2rml/) — the W3C Recommendation for relational-database-to-RDF
mapping — to *any* structured source: JSON, XML, CSV, relational databases, and more.

CARML implements the modular [RML specification](https://w3id.org/rml/portal), whose terms live in the
`http://w3id.org/rml/` namespace (conventionally bound to the `rml:` prefix).

## The building blocks

A mapping is a set of **Triples Maps**. Each Triples Map says: *iterate over this source, and for each record produce
these triples.*

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

<TriplesMap1> a rml:TriplesMap ;

  # 1. WHERE the data comes from, and how to iterate it
  rml:logicalSource [ a rml:LogicalSource ;
      rml:source [ a rml:RelativePathSource ; rml:path "student.json" ] ;
      rml:referenceFormulation rml:JSONPath ;
      rml:iterator "$.students[*]" ] ;

  # 2. HOW to build the subject IRI of each record's triples
  rml:subjectMap [ rml:template "http://example.com/{$.Name}" ] ;

  # 3. WHICH predicate–object pairs to emit per record
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [ rml:reference "$.Name" ] ] .
```

| Term | Role |
|------|------|
| `rml:LogicalSource` | the input (`rml:source`), how to read it (`rml:referenceFormulation`), and how to iterate (`rml:iterator`) |
| `rml:subjectMap` | builds the subject for each record (a `rml:template`, `rml:reference`, or `rml:constant`) |
| `rml:predicateObjectMap` | one or more predicate/object pairs to emit |
| `rml:referenceFormulation` | the query language for references, e.g. `rml:JSONPath`, `rml:XPath`, `rml:CSV`, `rml:SQL2008Query` |

## Term maps

Subjects, predicates, objects, and graphs are all produced by **term maps**, which take one of three forms:

- `rml:constant` — a fixed value.
- `rml:reference` — a single reference expression evaluated against the current record (e.g. a JSONPath).
- `rml:template` — a string template mixing literal text and `{reference}` placeholders.

## Beyond the core

RML is modular. On top of RML-Core, CARML supports:

- **[Logical Views](logical-view-pipeline.md)** (RML-LV) — declare reusable fields, nested iteration, and joins.
- **[Functions](../guides/functions.md)** (RML-FNML) — compute term values with custom logic.
- **[Logical Targets](../guides/targets.md)** (RML-IO) — route output to files with chosen serialization/compression.
- **Collections & Containers** (RML-CC) — generate `rdf:List`, `rdf:Bag`, `rdf:Seq`, `rdf:Alt`.

See [Conformance](../conformance.md) for the full support matrix.

!!! note "Backward compatibility"
    CARML also reads legacy RML (`http://semweb.mmlab.be/ns/rml#`) and R2RML (`rr:`) — even mixed into the same
    document — so existing mappings keep working. New mappings should prefer the `http://w3id.org/rml/` namespace.
