# Conformance

CARML is validated against the W3C RML test cases (one suite per [RML module](https://w3id.org/rml/portal)). The suites run as part of the build
(`carml-test-cases`), and each module is additionally exercised through the in-process DuckDB evaluator.

## Module support

| RML module | Status | What it covers |
|------------|--------|----------------|
| **RML-Core** | ✅ Supported | Bare logical source → triples |
| **RML-LV** | ✅ Supported | [Logical Views](guides/logical-views.md): fields, nested iteration, joins |
| **RML-IO** | ✅ Supported | Source access + [file logical targets](guides/targets.md) |
| **RML-IO (Registry)** | ✅ Supported | Real **MySQL** and **PostgreSQL** databases |
| **RML-FNML** | ✅ Supported | [Functions](guides/functions.md) |
| **RML-CC** | ✅ Supported | Collections & Containers: `rdf:List`, `rdf:Bag`, `rdf:Seq`, `rdf:Alt` |
| **RML-star** | ❌ Not yet supported | RDF-star quoted triples |

A small number of individual cases are skipped where they depend on capabilities outside CARML's current scope (e.g.
SQL Server, WoT/Kafka/MQTT streaming sources) or where upstream test fixtures are known to be incorrect.

## Specifications

The RML modules and their test suites are published via the [RML portal](https://w3id.org/rml/portal):
[Core](https://w3id.org/rml/core/spec), [LV](https://w3id.org/rml/lv/spec), [IO](https://w3id.org/rml/io/spec),
[FNML](https://w3id.org/rml/fnml/spec), [CC](https://w3id.org/rml/cc/spec), [Star](https://w3id.org/rml/star/spec).

## Backward compatibility

Alongside the modern RML namespace (`http://w3id.org/rml/`), CARML reads legacy RML (`http://semweb.mmlab.be/ns/rml#`) and
[R2RML](https://www.w3.org/TR/r2rml/) — including documents that mix vocabularies — so existing mappings continue to
run unchanged.
