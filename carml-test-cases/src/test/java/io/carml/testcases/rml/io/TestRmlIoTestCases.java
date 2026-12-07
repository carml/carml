package io.carml.testcases.rml.io;

import io.carml.testcases.rml.RmlTestCaseSuite;
import java.util.List;

class TestRmlIoTestCases extends RmlTestCaseSuite {

    @Override
    protected String getBasePath() {
        return "/rml/io/test-cases";
    }

    /**
     * Skip list for the rml-io conformance suite, audited fresh against the upstream test cases as
     * of the 2026-04-20 sync. Every entry has been verified to still fail in the current state and
     * the rationale below reflects what CARML actually emits vs. what the test fixture expects.
     *
     * <p>Tests are grouped by the underlying root cause. Within each group, each ID is a separate
     * conformance fixture that exhibits the same failure mode for the same reason.
     */
    @Override
    protected List<String> getSkipTests() {
        return List.of(
                // ====================================================================
                // Engine gaps — the test exercises a feature CARML does not implement.
                // ====================================================================

                // D2RQ-database source. The mapping declares
                // `rml:referenceFormulation rml:SQL2008Table` over a `d2rq:Database` source with
                // a MySQL driver and a `resource.sql`. CARML's
                // {@code CarmlLogicalSource.getReferenceFormulation()} contains a legacy
                // R2RML compatibility shim that overrides the declared formulation to
                // {@code ql:Rdb} whenever the source is a {@code DatabaseSource}. The plain
                // rml-io suite registers only the default (non-SQL) evaluator — no Vert.x
                // SQL client and no Testcontainers database — so no resolver matches
                // {@code ql:Rdb} and the run fails with:
                //   LogicalSourceResolverException: No logical source resolver found for
                //   reference formulation ...ql#Rdb. Resolvers available: CsvResolver,
                //   JsonPathResolver, XPathResolver
                // SQL test fixtures live in the rml-io-registry suite which spins up real
                // databases; this rml-io fixture cannot pass without one.
                "RMLSTC0006a",

                // ====================================================================
                // Upstream test fixture bug: 0004a's mapping declares no rml:null, but its
                // expected default.nq excludes id=5 (the empty-cells row) — same as 0004b/c
                // which DO declare rml:null "". Per the RML-IO CSV reference-formulation spec
                // (https://w3id.org/rml/io/spec/#csv-reference-formulation), empty CSV cells
                // are values, not null, by default. Either 0004a's mapping needs rml:null ""
                // added, or its expected output needs the empty-string triples.
                // ====================================================================
                // "RMLSTC0004a",  // re-check after upstream fix

                // ====================================================================
                // Test-case bugs — individual fixture issues, each with a distinct cause.
                // ====================================================================

                // RMLSTC0009a: fixture declares `hasError=true` for a CSV with quoted header
                // fields (`"id","name","age"`) and a mapping that references the columns
                // unquoted (`id`, `name`, `age`). RFC 4180 §2.5 — which the rml-io-registry
                // CSV spec cites as `[[CSV]]` — leaves "quoted vs unquoted field value
                // equivalence" implied but not explicit (its ABNF has
                // `field = (escaped / non-escaped)` with the DQUOTEs wrapping the content of
                // an `escaped` field). The W3C CSVW tabular-data-model spec §4.5 makes it
                // explicit: "presence or absence of quotes around a value within a CSV file is
                // a syntactic detail that is not reflected in the tabular data model." Under
                // both interpretations the parsed column names are `id`, `name`, `age`, so the
                // unquoted mapping references match. CARML's CSV reader (FastCSV) does this,
                // triples are produced correctly, and the `hasError=true` expectation
                // contradicts the conventional CSV interpretation. Failure:
                // AssertionFailedError ("Expected RuntimeException to be thrown, but nothing
                // was thrown").
                // The upstream README and metadata.csv now expect output and no error, but the
                // upstream manifest.ttl still declares `hasError=true`. Remove this skip when the
                // manifest follows.
                "RMLSTC0009a");
    }
}
