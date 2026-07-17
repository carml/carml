# Vocabulary & namespaces

CARML understands the modular RML vocabulary, plus legacy RML, R2RML, and several supporting vocabularies. The
constants are defined in the `io.carml.vocab` package of `carml-model`.

## Namespaces

| Prefix | IRI | Role |
|--------|-----|------|
| `rml:` | `http://w3id.org/rml/` | **RML** — Core, Logical Views, IO, Collections & Containers, and FNML all live here |
| `rr:` | `http://www.w3.org/ns/r2rml#` | R2RML (backward compatibility) |
| (legacy) | `http://semweb.mmlab.be/ns/rml#` | legacy RML (backward compatibility) |
| (legacy) | `http://semweb.mmlab.be/ns/fnml#` | legacy FNML |
| `fno:` | `https://w3id.org/function/ontology#` | Function Ontology |
| `grel:` | `http://users.ugent.be/~bjdmeest/function/grel.ttl#` | GREL functions |
| `idlab-fn:` | `https://w3id.org/imec/idlab/function#` | IDLab functions |
| `d2rq:` | `http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#` | database connection details |
| `dcat:` | `http://www.w3.org/ns/dcat#` | DCAT distribution sources |
| `formats:` | `http://www.w3.org/ns/formats/` | target serialization formats |
| `carml:` | `http://carml.taxonic.com/carml/` | CARML [extensions](../guides/extensions.md) (named streams, XML namespaces) |

!!! tip "One prefix to rule them all"
    In modern RML you no longer need separate `rr:` and `ql:` prefixes — Core, Views, IO, CC, and FNML terms are all under
    `rml:`. CARML still accepts the older prefixes for existing mappings.

## CARML extension ontology

The CARML-specific terms (`carml:Stream`, `carml:XmlDocument`, `carml:declaresNamespace`, …) are defined in
[`carml.ttl`](https://github.com/carml/carml/blob/main/carml.ttl) in the repository root.
