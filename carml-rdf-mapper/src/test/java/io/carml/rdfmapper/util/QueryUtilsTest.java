package io.carml.rdfmapper.util;

import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QueryUtilsTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final String REPO_CONTEXTS = "Person-Split.trig";

    private static final int REPO_CONTEXTS_NR_STATEMENTS = 22;

    private static final int REPO_CONTEXT_A_NR_STATEMENTS = 8;

    private static final int REPO_CONTEXT_C_NR_STATEMENTS = 9;

    private static final String EX = "http://example.org/";

    private static final String CONTEXT_A = EX + "A";

    private static final String CONTEXT_C = EX + "C";

    private Repository repo;

    @BeforeEach
    void setupRepo() {

        repo = new SailRepository(new MemoryStore());
        repo.init();

        try (RepositoryConnection conn = repo.getConnection()) {

            try (InputStream input = RdfObjectLoaderTest.class.getResourceAsStream(REPO_CONTEXTS)) {

                conn.add(input, "", RDFFormat.TRIG);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

            try (RepositoryResult<Statement> result = conn.getStatements(null, null, null)) {
                assertThat(result.stream().collect(toSet()))
                        .as("The in-memory store may not be empty")
                        .isNotEmpty();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    @AfterEach
    void shutdownRepo() {
        repo.shutDown();
    }

    @Test
    void modelGetter_givenSparqlQuery_ShouldReturnAllCorrespondingStatements() {
        String sparqlQuery = """
                CONSTRUCT {
                  ?s <http://schema.org/name> ?name .
                  ?s <http://schema.org/gender> ?gender
                }
                FROM NAMED <http://example.org/A>
                WHERE {
                  GRAPH ?g {
                    ?s <http://schema.org/name> ?name .
                    ?s <http://schema.org/gender> ?gender
                  }
                }
                """;

        Model model = QueryUtils.getModelFromRepo(repo, sparqlQuery);
        assertThat(model)
                .as("All statements corresponding to sparql query should be loaded")
                .hasSize(2);
    }

    @Test
    void modelGetter_givenSpecifiContexts_shouldLoadAllStatementsInRepo() {
        Model model = QueryUtils.getModelFromRepo(repo);
        assertThat(model)
                .as(String.format("The in-memory store should contain %s statemtents", REPO_CONTEXTS_NR_STATEMENTS))
                .hasSize(REPO_CONTEXTS_NR_STATEMENTS);
    }

    @Test
    void modelGetter_givenNoContext_shouldReturnAllStatementsInContexts() {
        Model model = QueryUtils.getModelFromRepo(repo, VF.createIRI(CONTEXT_A), VF.createIRI(CONTEXT_C));

        assertThat(model)
                .as(String.format(
                        "The in-memory store should contain %s statemtents",
                        REPO_CONTEXT_A_NR_STATEMENTS + REPO_CONTEXT_C_NR_STATEMENTS))
                .hasSize(REPO_CONTEXT_A_NR_STATEMENTS + REPO_CONTEXT_C_NR_STATEMENTS);
    }

    @Test
    void modelGetter_givenSingleContext_shouldLoadAllStatementsOfContext() {
        Model model = QueryUtils.getModelFromRepo(repo, VF.createIRI(CONTEXT_A));

        assertThat(model)
                .as(String.format("The in-memory store should contain %s statemtents", REPO_CONTEXT_A_NR_STATEMENTS))
                .hasSize(REPO_CONTEXT_A_NR_STATEMENTS);
    }
}
