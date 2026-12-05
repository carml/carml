# carml-jar, the command line

```console
java -jar carml-jar-X.jar [-v] <command> [options]
```

Two commands: `map` runs a mapping, `plan` recommends how to run one. `--help` after a command lists its options.
The CLI needs Java 25.

There are two builds with the same options. `carml-jar-rdf4j` writes RDF with RDF4J and `carml-jar-jena` with Apache
Jena. They differ in the output formats they offer, so run `map --help` to see the names your build accepts.

## `map`

```console
java -jar carml-jar-X.jar map -m ./mapping.ttl -rsl ./data -of nt -o out.nt
```

### Input

| Option | Value | Default | Meaning |
|--------|-------|---------|---------|
| `-m`, `--mapping` | path | required | A mapping file, or a directory that is searched recursively. Repeatable. |
| `-f`, `--format` | `ttl`, `nt`, `nq`, `rdf`, `jsonld`, `trig`, `n3`, ... | from the file extension | The RDF format of the mapping files. |
| `-r`, `-rsl`, `--rel-src-loc` | path | | The directory that source paths in the mapping are relative to. Overrides `rml:root`. |

### Output

| Option | Value | Default | Meaning |
|--------|-------|---------|---------|
| `-o`, `--output` | path | standard output | The output file. For an existing directory, the file `output` inside it. |
| `-F`, `-of`, `--outformat` | format name | `nq` | The output format. |
| `-P`, `--pretty` | | off | Pretty-print. Collects the whole output in memory first. |
| `-p`, `--prefixes` | `prefix=iri` or a prefix name, comma-separated | none | Prefixes to use in Turtle and TriG output. Repeatable. |
| `-M`, `-pm`, `--prefix-mapping` | path | a bundled prefix.cc list | JSON or YAML files that map prefix names to IRIs, for bare names given with `-p`. |
| `-b`, `--base-iri` | IRI | `http://example.org/` | The base for relative IRIs in the output. |
| `-l`, `--limit` | number | no limit | Stop after this many statements. Handy for a quick look at a large source. |

Only RDF is written to standard output. Logging goes to standard error.

### Execution

| Option | Value | Default | Meaning |
|--------|-------|---------|---------|
| `-E`, `--evaluator` | `auto`, `reactive`, `in-process-db` | `auto` | Which evaluator runs the views. Lower case only. |
| `--spill-to-disk` | | off | Use disk for inputs larger than memory. |
| `--in-process-db-memory` | size, such as `4GB` | from free memory | DuckDB's memory limit. Needs `--spill-to-disk`. |
| `--reactive-spill-threshold` | rows | `50000` | Parent rows above which a reactive join moves to DuckDB. Needs `--spill-to-disk`. |
| `--dedup` | `auto`, `none`, `view`, `full` | `auto` | The deduplication mode. |
| `--direct-serialization` | `auto`, `off` | `auto` | Whether DuckDB may write the output file itself. |
| `-S`, `--strict` | | off | Fail the run when a reference never produces a value. Turns off direct serialization. |
| `--metrics` | optional `host:port` | off | Serve Prometheus metrics on port 9092 and push them to a Pushgateway (default `localhost:9091`) at the end. |
| `-v`, `--verbose` | | errors only | `-v` info, `-vv` debug, `-vvv` trace. |

`references/scaling.md` explains the evaluator, spill, dedup and direct serialization options.

### Exit codes

0 success, 1 the mapping failed, 2 invalid command line.

## Prefixes

```console
java -jar carml-jar-X.jar map -m ./mapping.ttl -of ttl -p ex=http://example.com/,foaf
```

`ex=http://example.com/` declares a prefix inline. A bare name such as `foaf` is looked up in the bundled prefix.cc
list, or in your own file given with `-pm`.

## Standard input

A mapping whose source is an unnamed `carml:Stream` reads standard input:

```turtle
@prefix carml: <http://carml.taxonic.com/carml/> .

rml:logicalSource [ a rml:LogicalSource ;
    rml:source [ a carml:Stream ] ;
    rml:referenceFormulation rml:JSONPath ;
    rml:iterator "$.people[*]" ] ;
```

```console
cat data.json | java -jar carml-jar-X.jar map -m ./mapping.ttl > out.nq
```

## Logical targets

When a mapping declares `rml:logicalTarget`, the CLI writes those files without any option. Triples without a target
go to `-o` or standard output. A relative target path is resolved against the working directory, or against the mapping's
directory when the target has `rml:root rml:MappingDirectory`.

## `plan`

```console
java -jar carml-jar-X.jar plan -m ./mapping.ttl --source-iterations people.csv=12950390
```

`plan` reads the mapping, not the data. For each triples map it prints the source, the joins, the evaluator it
recommends and whether the map's shape qualifies for direct serialization. It ends with a `map` command that has the
recommended options filled in. Run it before a large job.

| Option | Value | Meaning |
|--------|-------|---------|
| `-m`, `-f`, `-rsl` | | As for `map`. |
| `--source-iterations` | `name=count` | The number of records in a source. Repeatable. The name is the one `plan` prints for the source. |
| `-i`, `--interactive` | | Ask for the counts that are missing. |

The recommendation depends on size, so give the counts when you know them (`wc -l` is enough for CSV). `plan`
recommends DuckDB for a triples map with joins unless every source involved has at most 100,000 records, and for one
without joins when its source has more than 100,000.

"Eligible" for direct serialization in the plan is about the mapping's shape only. The data and your `map` options
can still rule it out.

## Docker

The carml-jar repository has a Dockerfile. Its working directory is `/data`:

```console
docker run -v "$PWD":/data carml map -m ./mapping.ttl -of nt -o out.nt
```
