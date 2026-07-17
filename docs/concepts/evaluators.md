# Evaluators & selection

Once a mapping is resolved into an effective [Logical View](logical-view-pipeline.md), CARML evaluates it with a
**`LogicalViewEvaluator`**. Multiple evaluators are available, and the engine picks the best one **per view**.

## The available evaluators

| Evaluator | Module | Strategy |
|-----------|--------|----------|
| **Reactive** (default) | `carml-logical-view` | Streams records with Project Reactor; in-memory joins, optional disk spill |
| **Native reactive SQL** | `carml-logical-view-sql-mysql` / `-postgresql` | Pushes the whole view down to the source DB over a reactive Vert.x SQL client; cursor-streamed |
| **In-process DuckDB** | `carml-logical-view-duckdb` | Compiles the view to a single DuckDB SQL query over JSON/CSV/attached SQL |

The reactive evaluator is the universal fallback and works for any source. The SQL and DuckDB evaluators are added by
putting their modules on the classpath.

## How selection works

Each evaluator factory inspects a view and reports a **match score** (no match, weak, or strong). The engine selects
the **highest-scoring** evaluator for that view:

- **Native reactive SQL** matches strongly when *all* of a view's sources are the *same* SQL database — so it wins for
  pure single-database views.
- **DuckDB** matches when all sources are DuckDB-compatible (JSON, CSV, or attachable SQL).
- **Reactive default** weakly matches everything, so it always provides a fallback (e.g. for XML or named streams,
  which the SQL/DuckDB evaluators decline).

Because selection is per view, a single mapping can mix evaluators — for instance, a DuckDB-evaluated CSV join
alongside a reactively-evaluated XML source.

## Forcing a strategy

From the **CLI**, `--evaluator` overrides automatic selection:

| Mode | Behavior |
|------|----------|
| `auto` (default) | per-view selection as described above |
| `reactive` | force the reactive evaluator for all views |
| `in-process-db` | force the DuckDB evaluator for all views |

From the **library**, supply your own `logicalViewEvaluatorFactory(...)` (and, for the reactive evaluator's joins, a
`joinExecutorFactory(...)`) on the builder.

!!! info "CLI vs library: SQL sources"
    The native reactive SQL evaluators ship as library modules. The packaged CLI reaches SQL databases through the
    DuckDB evaluator's `ATTACH` mechanism rather than the native reactive-SQL path. Both produce the same RDF; they
    differ in execution engine.

Next: see [Scaling & spill-to-disk](../guides/scaling.md) for tuning these evaluators on large data.
