# Deduplication

A mapping can emit the same triple more than once — for example when source rows repeat, or when several triples maps
produce overlapping output. CARML can remove these duplicates, and chooses *how hard to work at it* based on what it can
prove about the data.

## Modes

Set the mode on the builder with `dedupMode(DedupMode.…)`, or on the CLI with `--dedup`:

| Mode | Behavior |
|------|----------|
| `AUTO` (default) | Annotation-driven. No annotations → no dedup. Primary-key or covering unique+not-null → no dedup (provably unique). Not-null on all projected fields → simple-equality dedup. Otherwise → exact dedup. Bare logical sources default to no dedup. |
| `NONE` | Never deduplicate. Fastest, but emits duplicates. |
| `VIEW` | Keep the no-op where data is provably unique, but escalate unannotated views to exact dedup. |
| `FULL` | `VIEW` plus a statement-level `distinct` over the assembled output, catching cross-triples-map duplicates. Memory grows with distinct output size. |

## Why annotations matter

[Structural annotations](../concepts/logical-view-pipeline.md#view-level-optimizations-applied-to-every-mapping) —
primary key, unique, not-null — let the engine *skip* deduplication where it would be wasted work. Annotating your views
is the most effective way to keep large mappings fast.

## Performance note

`NONE` skips dedup bookkeeping, but every duplicate still flows through serialization. For duplicate-heavy mappings,
`VIEW` or `FULL` can be *net faster* end-to-end, because serialization is frequently the bottleneck. Measure on
representative data.

```console
java -jar carml-jar-X.jar map -m mapping.ttl --dedup view
```
