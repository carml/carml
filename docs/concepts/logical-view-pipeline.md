# The LogicalView pipeline

CARML's defining architectural choice is that **every mapping is evaluated as a Logical View.** There is no separate
"simple" and "view" code path. This unification is what lets the engine apply the same structural optimizations — join
pushdown, deduplication, view decomposition — to *all* mappings.

## What is a Logical View?

A [Logical View](../guides/logical-views.md) (`rml:LogicalView`) is a declarative, relational-style description of a
source: a set of named **fields**, optional nested **iteration**, and **joins** to other views. A Triples Map can use a
Logical View directly as its `rml:logicalSource`.

But you don't have to write one. When a Triples Map uses a bare `rml:LogicalSource`, CARML **wraps it into a synthetic
Logical View** automatically — each referenced expression becomes a field, and each joining `rml:RefObjectMap` becomes a
left join. Either way, the engine ends up with an *effective view* to evaluate.

```mermaid
flowchart TD
    A[Set of TriplesMaps] --> B{logicalSource type?}
    B -- "explicit rml:LogicalView" --> C[resolveExplicit]
    B -- "bare rml:LogicalSource" --> D[resolveImplicit<br/>ImplicitViewFactory.wrap]
    C --> E[ResolvedMapping<br/>effectiveView : LogicalView]
    D --> E
    E --> F[LogicalViewEvaluator<br/>selected per view]
    F --> G[Flux&lt;ViewIteration&gt;]
    G --> H[RDF term generation]
    H --> I[Flux&lt;Statement&gt;]
```

## How resolution works

The `MappingResolver` turns a set of Triples Maps into evaluable `ResolvedMapping`s:

1. **Dependency ordering** — build a graph from `rml:RefObjectMap` parent links, check for cycles, and topologically
   sort so parents are available to their children.
2. **Resolve each map** to an *effective view*:
   - **Explicit** (`resolveExplicit`) — validate the declared view, eliminate redundant self-joins, record field
     provenance, and run view decomposition.
   - **Implicit** (`resolveImplicit`) — `ImplicitViewFactory.wrap(...)` derives a view from the bare logical source:
     references become `ExpressionField`s, joining ref-object maps become left joins.
3. **Emit `ResolvedMapping`s** carrying the original Triples Map, the `effectiveView`, field origins, and dependency
   information.

## View-level optimizations (applied to every mapping)

Because all mappings become views, these optimizations are universal:

- **Structural annotations** — primary-key, unique, not-null, and foreign-key annotations drive smarter execution
  (e.g. skipping deduplication where the data is provably unique, upgrading `LEFT` joins to `INNER`).
- **View decomposition** — a Triples Map's predicate-object maps are split into groups by their functional
  dependencies, each evaluated with a narrower projection and `DISTINCT`, eliminating duplicate triples from
  over-determined fields.
- **Self-join elimination** — a join back to the same source on a key with a uniqueness guarantee is inlined as fields
  instead of executed.
- **Shared source caching** — a source referenced by multiple views or join parents is parsed at most once.

## Evaluators

The effective view is handed to a `LogicalViewEvaluator`, chosen per view by capability match. See
[Evaluators & selection](evaluators.md) for how the reactive, native-SQL, and DuckDB evaluators are picked.
