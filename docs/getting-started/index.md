# Getting started

There are two ways to use CARML:

- **[As a library](library.md)** — embed the engine in your Java application and drive it from code.
- **[From the command line](cli.md)** — run mappings with the [carml-jar](https://github.com/carml/carml-jar) CLI.

Both run the same engine, so the concepts and guides on this site apply equally.

## Prerequisites

| | Requirement |
|--|--|
| **Use CARML as a library** | Java 17+ (Java 21 if your mapping invokes FNML idlab functions at runtime) |
| **Run the CLI** | Java 21+ |
| **Build CARML from source** | Java 21+ (enforced by `maven-enforcer-plugin`) |

CARML targets Java 17 bytecode for library consumers. The CLI requires Java 21 (virtual-thread execution and the
upstream `idlab-functions-java` artifact, which ships Java 21 bytecode).

## Next steps

1. Pick your path: [library](library.md) or [CLI](cli.md).
2. Learn the model: [RML in a nutshell](../concepts/rml.md).
3. Map your sources: [Data sources](../guides/sources.md).
