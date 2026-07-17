# Logical Views

A **Logical View** (`rml:LogicalView`, from RML-LV) is a declarative, relational-style description of a source. Instead
of repeating reference expressions and reference-object joins across triples maps, you declare named **fields**, nested
**iteration**, and **joins** once, then map over the resulting view.

See [The LogicalView pipeline](../concepts/logical-view-pipeline.md) for how views fit into the engine — including the
fact that *every* mapping is evaluated as a view, whether you declare one or not.

## Fields

A view is built `rml:viewOn` a logical source (or another view), with `rml:field`s:

- **`rml:ExpressionField`** — a named value from a reference expression.
- **`rml:IterableField`** — a nested iteration that itself contains fields, for un-nesting arrays/sub-elements.

```turtle
@prefix rml: <http://w3id.org/rml/> .
@prefix :    <http://example.org/> .

:jsonSource a rml:LogicalSource ;
  rml:source [ a rml:RelativePathSource ; rml:path "people.json" ] ;
  rml:referenceFormulation rml:JSONPath ;
  rml:iterator "$.people[*]" .

:personView a rml:LogicalView ;
  rml:viewOn :jsonSource ;
  rml:field [ a rml:ExpressionField ; rml:fieldName "name" ; rml:reference "$.name" ] ;
  rml:field [ a rml:IterableField ;   rml:fieldName "item" ; rml:iterator "$.items[*]" ;
      rml:field [ a rml:ExpressionField ; rml:fieldName "type" ; rml:reference "$.type" ] ] .
```

## Mapping over a view

A Triples Map references the view as its logical source and addresses fields by name (including dotted paths into
nested iterables):

```turtle
:personMap a rml:TriplesMap ;
  rml:logicalSource :personView ;
  rml:subjectMap [ rml:template "http://example.org/person/{name}/item/{item.type}" ] ;
  rml:predicateObjectMap [
    rml:predicate :hasItemType ;
    rml:objectMap [ rml:reference "item.type" ] ] .
```

## Joins

Views can declare joins to other views, expressed as fields of the joined view. The engine pushes joins down to the
evaluator (a SQL `JOIN` for the DuckDB and native-SQL evaluators; an in-memory or spillable hash join for the reactive
evaluator) and applies structural optimizations such as self-join elimination and `LEFT`→`INNER` upgrades.

!!! tip "Why it matters even if you never write a view"
    Because bare logical sources are wrapped into implicit views, the optimizations described here — join pushdown,
    deduplication, view decomposition — apply to ordinary RML-Core mappings too.
