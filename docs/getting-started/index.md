# Getting started

You can use CARML in two ways:

- [As a library](library.md), from Java code.
- [From the command line](cli.md), with the [carml-jar](https://github.com/carml/carml-jar) CLI.

Both run the same engine, so the concepts and guides apply to either.

## Java versions

| Use | Requirement |
|-----|-------------|
| CARML as a library | Java 17 or newer |
| The CLI | Java 21 or newer |
| Building CARML from source | Java 21 or newer |

The library is compiled to Java 17 bytecode. The CLI is compiled for Java 21 and uses virtual threads.

One caveat for library users: the IDLab function library
(`be.ugent.idlab.knows:idlab-functions-java`) is compiled for Java 21, so a library user who registers it needs
Java 21 as well. The condition functions CARML ships itself do not.

## Next steps

1. Follow the [library](library.md) or [CLI](cli.md) page.
2. Read [RML in a nutshell](../concepts/rml.md) if RML is new to you.
3. Look up your source format in [Data sources](../guides/sources.md).
