# Large inputs, speed and duplicates

Contents: [evaluators](#evaluators), [a recipe for a large run](#a-recipe-for-a-large-run),
[direct serialization](#direct-serialization), [spill to disk](#spill-to-disk), [deduplication](#deduplication),
[structural annotations](#structural-annotations).

## Evaluators

CARML turns every triples map into a logical view, and an evaluator turns the view into rows. There are three, and
one is picked per view.

| Evaluator | Reads | How it runs a view |
|-----------|-------|--------------------|
| Reactive | JSON, XML, CSV, input streams | Streams the source of a run with one triples map and no join. With more triples maps, or any join, it keeps every source in memory. |
| DuckDB | JSON and CSV files, MySQL, PostgreSQL | Compiles the view, joins included, to one query in an in-process DuckDB database. |
| Native SQL | MySQL, PostgreSQL | Sends one SQL query, joins included, to the database. Library only. |

DuckDB declines XML, `carml:Stream` sources, compressed JSON, zip, tar and UTF-16 files, and a view that uses a
function in a field or a join condition. The reactive evaluator takes those. It cannot read SQL.

For a large CSV or SQL input, and for any large join, DuckDB is the one to use. With the CLI default `-E auto` thatIk heb mijn informatiemodel en (deels mijn) begrippenkader in EA uitgewerkt van het informatiemodel LASREG (lasreg.nl). Ik heb ooit Imvertor gebruikt om het model te exporteren naar HTML en naar RDF voor een andere model. Ik ben getipt door iemand van Geonovum om ook eens te kijken naar de mogelijkheden van Modeldesk. Ik wil mijn model leesbaar op internet publiceren (html iets) en mijn begrippenkader (en evt waardelijsten) in ieder geval te exporteren. Voor het begrippenkader zoek ik evt ook een eenvoudige NLSBB beheeromgeving. LASREG is verder een klein model en Boomregister een kleine organisatie, maar ik ben wel benieuwd wat jullie ons kunnen bieden. Hebben jullie binnenkort opties voor een korte demo?
already happens wherever DuckDB can run the view. In the library, DuckDB is used when `carml-logical-view-duckdb` is
on the classpath.

### Large JSON files

JSON is the format that scales worst. Know these facts before promising a large JSON run:

- DuckDB reads a JSON file of up to 50 MB as one value, in memory. A larger file is first copied to
  newline-delimited JSON and DuckDB streams that copy. With `--spill-to-disk` the copy goes where DuckDB's temporary
  files go, and to the JVM's temporary directory otherwise. It needs room for a second copy of the file.
- The copy is only made when the iterator walks to an array by property names, such as `$[*]` or `$.orders[*]`, and
  the records are JSON objects. With a recursive descent (`..`), a slice or a union in the iterator, DuckDB reads the
  whole file in memory.
- Memory use is well above DuckDB's limit. Measured on a 1 GB file with nested arrays: it failed with
  `--in-process-db-memory=256MB`, and completed with `1GB` while the process used 5.6 GB.
- The reactive evaluator (`-E reactive`) streams only in a run of one triples map without joins. Any second triples
  map, on the same file or another, makes it keep every source in memory. One plain triples map per run streams.
- A term map that reads a JSON field rules out direct serialization, because a JSON value can carry a datatype of
  its own. In practice a JSON mapping never takes it.

So for a JSON file much larger than memory, do not hand over a command untested. Say that it is unverified, and
prefer one of these: split the file into parts that fit, export CSV instead (DuckDB spills CSV and can write the
output directly), or run one triples map per run on the reactive evaluator. Test on a file large enough to matter:
anything under 50 MB takes the in-memory path and predicts nothing about the full run.

## A recipe for a large run

1. Ask `plan` what it recommends, with record counts if you have them:
   `java -jar carml-jar-X.jar plan -m ./mapping.ttl --source-iterations people.csv=12950390`.
   `plan` does not read the data.
2. Write N-Triples or N-Quads to a file with `-o`. Do not use `-P`.
3. Leave `--dedup` at `auto`. Do not use `--dedup full` on a large output.
4. Add `--spill-to-disk` when the input, or the parent side of a join, may not fit in memory.
5. Cap the JVM heap with `-Xmx` when memory is shared, for example `java -Xmx4g -jar ...`. DuckDB's memory is
   outside the heap. `--in-process-db-memory` sets its limit, only together with `--spill-to-disk`, and the process
   can still use several times that.
6. Run with `-v` and read whether direct serialization was used. If it was not, `-vv` gives the reason.

```console
java -Xmx4g -jar carml-jar-X.jar map -m ./mapping.ttl -rsl ./data -of nt -o out.nt --spill-to-disk -v
```

## Direct serialization

For some mappings the CLI skips the mapping engine. DuckDB reads the sources, builds the N-Triples or N-Quads lines
in SQL and writes the file itself. It is the fastest path, it is on by default, and it is all or nothing: if one
triples map does not qualify, the whole run goes through the engine. The result is the same RDF either way.

The command line must have all of these:

1. `-o` with an output file.
2. `-of nt` or `-of nq`, without `-P`.
3. No `--limit`.
4. Not `-E reactive`.
5. No view that needs deduplication. `--dedup full` rules it out, and so does `--dedup view` unless every view has a
   key that proves its rows distinct.
6. No `--strict`.

The mapping must have no logical targets, and only term maps DuckDB can render exactly:

- **These qualify.** Constants. IRI templates that start with an absolute IRI, such as
  `http://example.com/person/{id}`. Literals from a reference or a template, with a constant language tag, or a
  constant datatype that is `xsd:string`, `xsd:integer` or not an XSD type. `rml:class`.
- **These do not.** `rml:parentTriplesMap`. Functions and `rml:condition`. `rml:gather`. Blank nodes built from data.
  An IRI from `rml:reference`, or from a template that relies on the base IRI. A language tag or datatype taken from
  the data. XSD datatypes other than `xsd:string` and `xsd:integer`. A graph map when the output is `nt`.

The data must also cooperate, which is checked after the sources are opened:

- Every column a term map reads must be a plain string. CSV columns are. Typed SQL columns and JSON fields are not.
- Values that go into an IRI template may only contain `A-Z`, `a-z`, `0-9`, `.`, `_`, `~` and `-`.

If a check fails, nothing has been written and the run starts over in the engine.

When speed matters and a mapping almost qualifies, the usual fixes are:

- Replace an `rml:parentTriplesMap` that has no join condition with an object map that repeats the parent's subject
  template.
- Cast typed SQL columns to text in the query.
- Use the absolute IRI in every template.

Differences in the output file: the order of the lines, and non-ASCII characters in literals are written as UTF-8
where the engine writes `\uXXXX` escapes. Use `--direct-serialization=off` if you need the engine's form, or if you
collect `--metrics`, which a direct run does not report per triples map.

From the library the direct path is never taken by itself. Call `tryMapDirectToFile`. See `library.md`.

## Spill to disk

```console
java -jar carml-jar-X.jar map -m ./mapping.ttl -o out.nq --spill-to-disk
```

`--spill-to-disk` changes both evaluators:

- **DuckDB** uses a database file instead of memory, and sets its memory limit and thread count from what the machine
  has free. `--in-process-db-memory=4GB` sets the limit yourself.
- **Reactive** runs a join in DuckDB once the parent side has more than `--reactive-spill-threshold` rows (default
  50000).

Both of those options are ignored without `--spill-to-disk`.

The database file goes to the JVM's temporary directory (`-Djava.io.tmpdir=...` moves it). DuckDB's own temporary
files go to `/carml-spill` when that directory exists, and next to the database file otherwise. In a container, mount
a volume with enough room:

```console
docker run -v "$PWD":/data -v /big/disk:/carml-spill carml map --spill-to-disk -m ./mapping.ttl -o out.nq
```

## Deduplication

A mapping can produce the same triple more than once: the source repeats a row, two triples maps produce the same
triple, or multi-valued references multiply. CARML does not remove duplicates unless it has a reason to.

| `--dedup` | Plain logical source, or view without annotations | View with annotations |
|-----------|---------------------------------------------------|-----------------------|
| `auto` (default) | No deduplication | Rows are deduplicated unless a key proves them distinct |
| `none` | No deduplication | No deduplication |
| `view` | Rows are deduplicated | Rows are deduplicated unless a key proves them distinct |
| `full` | As `view`, and duplicate statements are removed from the whole output | Same |

`auto` and `view` compare rows of one view, on the fields the triples map uses. Only `full` compares statements, and
it remembers every distinct statement, so its memory grows with the output.

Choosing:

- The output goes into a triple store, which drops duplicates anyway: `auto`.
- You need a file without duplicates and the output fits in memory: `full`.
- You need a file without duplicates and the output is large: write N-Triples with `auto`, then `sort -u out.nt`.
- A source with many repeated rows: `view` can be faster than `none`, because duplicates are not serialized.

`view` and `full` switch off direct serialization for most mappings.

## Structural annotations

Declaring a primary key, unique key, not-null, foreign key or inclusion annotation on a logical view lets CARML:

- skip deduplication when a key proves rows distinct, which also keeps `--dedup view` eligible for direct
  serialization,
- run a left join as an inner join when the child's join fields are declared not null and a foreign key or
  inclusion annotation maps them to the parent's join fields. A row without a match is then dropped, so declare both
  only when every row has one,
- drop a join when no field of the join is used and a foreign key maps the child's join fields to the parent's join
  fields. An inner join also needs those child fields declared not null,
- replace a join between two views on the same source, on a key of the parent, with a read from the same row.

None of this applies to a plain logical source, which has no annotations. If a large mapping joins tables whose keys
you know, writing it with logical views and annotations is the main mapping-level optimization. The syntax is in
`mappings.md`. CARML trusts annotations without checking them, so declare only what is true of the data.
