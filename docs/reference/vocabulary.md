# Vocabulary and namespaces

The namespaces CARML reads in a mapping.

## RML

| Prefix | IRI | Used for |
|--------|-----|----------|
| `rml:` | `http://w3id.org/rml/` | RML: Core, LV, IO, FNML and CC all use this one namespace |
| `rr:` | `http://www.w3.org/ns/r2rml#` | R2RML, in legacy mappings |
| `rml:` (legacy) | `http://semweb.mmlab.be/ns/rml#` | Legacy RML |
| `ql:` | `http://semweb.mmlab.be/ns/ql#` | Legacy reference formulations |
| `fnml:` | `http://semweb.mmlab.be/ns/fnml#` | Legacy FNML |

## Sources and targets

| Prefix | IRI | Used for |
|--------|-----|----------|
| `d2rq:` | `http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#` | Database connections |
| `dcat:` | `http://www.w3.org/ns/dcat#` | Distributions as sources |
| `csvw:` | `http://www.w3.org/ns/csvw#` | CSV tables and dialects |
| `formats:` | `http://www.w3.org/ns/formats/` | Serialization formats of targets |
| `carml:` | `http://carml.taxonic.com/carml/` | CARML [extensions](../guides/extensions.md) |

## Functions

| Prefix | IRI | Used for |
|--------|-----|----------|
| `fno:` | `https://w3id.org/function/ontology#` | Function declarations |
| `fnoi:` | `https://w3id.org/function/vocabulary/implementation#` | Java implementations |
| `fnom:` | `https://w3id.org/function/vocabulary/mapping#` | Bindings of functions to methods |
| `grel:` | `http://users.ugent.be/~bjdmeest/function/grel.ttl#` | GREL functions |
| `idlab-fn:` | `https://w3id.org/imec/idlab/function#` | IDLab functions |

Java constants for most of these are in the `io.carml.vocab` package of `carml-model`.
