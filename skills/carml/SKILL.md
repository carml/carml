---
name: carml
description: Write RML mappings and run them with CARML, the RML engine that turns JSON, XML and CSV files and relational databases into RDF. Use this skill whenever the task involves CARML, carml-jar, RdfRmlMapper, an RML or R2RML mapping (rml:TriplesMap, rml:logicalSource, rml:LogicalView, rr:), generating RDF or a knowledge graph from structured data with a declarative mapping, or tuning such a run for large inputs. Use it even when the user only says "map this CSV to RDF" or "convert this JSON to triples" and CARML is available or a reasonable choice.
---

# CARML

CARML is a Java RML engine. It reads a mapping written in RML and turns JSON, XML and CSV files and MySQL or
PostgreSQL tables into RDF. You can run it two ways, and both use the same engine:

- **carml-jar**, a command-line tool. Use it unless the user is writing Java.
- **The library**, `io.carml:carml-engine`, from Java 17 or newer.

This skill describes CARML 1.0. Older versions (0.4.x) behave differently, so check which one you have.

## Reference files

Read the one that matches the task before you write anything substantial.

| File | Read it when |
|------|--------------|
| `references/mappings.md` | Writing or debugging a mapping: sources, term maps, joins, logical views, functions, targets, collections. |
| `references/cli.md` | Running carml-jar: every option, output formats, stdin, `plan`, exit codes. |
| `references/library.md` | Calling CARML from Java: dependencies, the builder, streaming, functions, targets, Jena. |
| `references/scaling.md` | The input is large, a run is slow or out of memory, or the output has duplicates. |

## Getting CARML

Check what is already there first: a `carml-jar-*.jar` on disk, a `carml` Docker image, or `io.carml` dependencies in
the project's build file.

The build needs JDK 21 and Maven.

```console
git clone -b rml-cg https://github.com/carml/carml.git
(cd carml && mvn -Pquick install)        # installs io.carml:*:1.0.0-SNAPSHOT into ~/.m2

git clone -b rml-cg https://github.com/carml/carml-jar.git
(cd carml-jar && mvn -Pquick package)
```

The CLI jars are then in `carml-jar/carml-app/carml-app-rdf4j/target/` and `.../carml-app-jena/target/`. Use the
`carml-jar-rdf4j-*.jar` or `carml-jar-jena-*.jar`, not the `original-` one. The CLI needs Java 21 to run.

## The workflow

1. **Look at the data first.** Read the first records of each source. Note the exact column names or JSON keys, which
   values can be empty, and which values repeat. A mapping written without looking is usually wrong in the references.
2. **Write the mapping** in the `http://w3id.org/rml/` namespace. See the rules below and `references/mappings.md`.
3. **Run it on a small sample with `--strict`** and read the output. `--strict` fails the run when a reference never
   produced a value, which catches a misspelt JSON key or XPath. Without it the triple is silently missing. A
   misspelt CSV column fails the run either way when DuckDB reads the file.
4. **Check the output**: count the statements, look for a subject you know should be there, and look for duplicates.
5. **Then run the full input**, without `--strict` if you want direct serialization, with the options from
   `references/scaling.md` when the input is large.

A first run, from the directory that holds the mapping and the data:

```console
java -jar carml-jar-rdf4j-*.jar map -m mapping.ttl --strict -of nt
```

## Rules that prevent most mistakes

### Write current RML

Use `@prefix rml: <http://w3id.org/rml/> .` for everything: `rml:logicalSource`, `rml:subjectMap`, `rml:template`,
`rml:reference`, `rml:predicateObjectMap`, `rml:parentTriplesMap`. CARML still loads R2RML (`rr:`) and legacy RML
(`http://semweb.mmlab.be/ns/rml#`, `ql:`), so leave an existing mapping in the vocabulary it uses. Do not mix old and
new terms in one mapping, and do not write new mappings in the old ones.

CARML implements the RML modules Core, LV (logical views), IO (sources and targets), FNML (functions) and CC
(collections). It does not support RML-star, Parquet, SQL Server, SPARQL endpoints, or sources other than files, HTTP
URLs, input streams, MySQL and PostgreSQL.

### References depend on the source format

- **CSV**: the reference is the column name, case-sensitive, with no iterator. `rml:reference "name"`.
- **JSON**: the reference is a JSONPath relative to the iterator. `rml:iterator "$.people[*]"`,
  `rml:reference "$.name"`. In a template write `{$.name}`.
- **XML**: the reference is an XPath relative to the iterator. `rml:iterator "/people/person"`,
  `rml:reference "name"` or `"@id"`.
- **SQL**: the reference is a column name of the query result.
- **Logical view**: the reference is a field name, and a nested field is `parent.child`.

### Source paths

A relative `rml:path` with no `rml:root` is resolved against the working directory. With
`rml:root rml:MappingDirectory` it is resolved against the directory of the mapping file. `-rsl <dir>` on the CLI, or
`fileResolver(Path)` in the library, overrides both and is the most predictable choice when the data is elsewhere.

Keep `rml:path` relative. After a run, check the statement count that `-v` prints against the size of the source.

### Empty values, repeated values

- An empty CSV cell is an empty string, not a missing value. With `rml:datatype xsd:integer` it fails the run. To
  treat empty cells as missing, add `rml:null ""` to the source:
  `rml:source [ a rml:RelativePathSource ; rml:path "people.csv" ; rml:null "" ]`.
- A missing value produces no triple. That is normal RML behaviour and not an error.
- A reference that returns several values, such as `$.tags[*]`, produces one triple per value. It also makes one row
  per value, so every other statement of that triples map is written once per value, and two such references
  multiply. Give each multi-valued reference a triples map of its own, with only the subject and that one predicate,
  or flatten it with an iterable field in a logical view.
- CARML does not remove duplicate statements by default. See deduplication in `references/scaling.md`.

### Choose the output format on purpose

- `nt` and `nq` stream, and are the only formats that can use the fast direct path. Use them for anything large.
- `ttl` and `trig` have no prefixes unless you pass `-p`, for example `-p ex=http://example.com/,foaf`.
- `-P` (pretty printing) holds the whole output in memory.
- Without `-o` the RDF goes to standard output and logging to standard error, so `> out.nt` is safe.

### The engine picks an evaluator per source

You rarely need to choose. With `-E auto`, the default, DuckDB runs the CSV, JSON and SQL sources it can and the
reactive evaluator runs the rest, such as XML and standard input. Force one only for a reason:

- `-E reactive` when you want to compare the two evaluators, or for a large JSON file read by one triples map per
  run. It cannot read SQL sources.
- `-E in-process-db` when you want a run to fail instead of falling back.

Details are in `references/scaling.md`.

### Functions need an implementation

A mapping can call a function with `rml:functionExecution`, but CARML only ships five: `idlab-fn:isNull`,
`idlab-fn:isNotNull`, `idlab-fn:equal`, `idlab-fn:notEqual` and `grel:controls_if`. Any other function, including the
rest of GREL and IDLab, must be registered from Java. The CLI cannot register functions from the command line. If the
task is CLI-only, prefer cleaning the data in SQL (`rml:SQL2008Query`) or before mapping over reaching for a function.

## When a run fails

| Symptom | Likely cause |
|---------|--------------|
| `Source file not found` or `File does not exist at path ...` | The path is resolved against the wrong directory. Pass `-rsl`. |
| `Binder Error: ... does not have a column named "x"` | A reference names a CSV column that does not exist. Column names are case-sensitive. |
| Output is empty or a predicate is missing, no error | A reference matches nothing. Run with `--strict`. |
| `Failed to normalize value '' with datatype ...` | Empty CSV cells under a typed object map. Add `rml:null ""` to the source. |
| `Out of Memory Error` from DuckDB on a JSON file | JSON needs far more memory than CSV. Raise `--in-process-db-memory`, which only works with `--spill-to-disk`, and read large JSON files in `references/scaling.md`. |
| `-E reactive` fails on a database source | The reactive evaluator has no SQL reader. Use `auto`. |
| `-E in-process-db` fails on XML or stdin | DuckDB cannot read those. Use `auto`. |
| A function is "not found" or produces nothing | No implementation registered. See `references/library.md`. |
| Out of memory, or very slow joins | See `references/scaling.md`: `--spill-to-disk`, `nt` output, no `-P`, no `--dedup full`. |
| Many repeated statements | Multi-valued references multiplying, or repeated source rows. See deduplication. |

Exit codes: 0 success, 1 the mapping failed, 2 a mistake in the command line. `-v` prints a statement count, `-vv`
adds debug detail including why direct serialization was or was not used.
