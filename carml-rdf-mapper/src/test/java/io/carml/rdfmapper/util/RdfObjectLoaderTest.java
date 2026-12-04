package io.carml.rdfmapper.util;

import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.Iterables;
import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.apache.commons.lang3.StringUtils;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.UnsupportedRDFormatException;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@SuppressWarnings("java:S1135")
class RdfObjectLoaderTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final String REPO_CONTEXTS = "Person-Split.trig";

    private static final String EX = "http://example.org/";

    private static final String CONTEXT_C = EX + "C";

    private Repository repo;

    private Model model;

    private static final Function<Model, Set<Resource>> SELECT_ALL_RESOURCES =
            statements -> Set.copyOf(statements.subjects());

    private static final Function<Model, Set<Resource>> SELECT_PERSONS = statements -> Set.copyOf(statements
            .filter(null, RDF.TYPE, VF.createIRI(Person.SCHEMAORG + "Person"))
            .subjects());

    private static final Function<Model, Set<Resource>> SELECT_ADDRESSES = statements -> Set.copyOf(statements
            .filter(null, VF.createIRI(PostalAddress.SCHEMAORG_POSTALCODE), null)
            .subjects());

    private static final UnaryOperator<Model> UPPERCASER = statements -> statements.stream()
            .map(statement -> {
                if (statement.getObject() instanceof Literal) {
                    return upperCaseStatementLiteral(statement);
                }
                return statement;
            })
            .collect(ModelCollector.toModel());

    private static Statement upperCaseStatementLiteral(Statement st) {
        return VF.createStatement(
                st.getSubject(),
                st.getPredicate(),
                VF.createLiteral(StringUtils.upperCase(st.getObject().stringValue())));
    }

    @BeforeEach
    void loadData() {

        try (InputStream input = RdfObjectLoaderTest.class.getResourceAsStream("Person-and-Event.jsonld")) {

            model = Rio.parse(input, "", RDFFormat.JSONLD);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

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
    void personLoader_givenPersonSelector_shouldLoadFourPeople()
            throws RDFParseException, UnsupportedRDFormatException {

        Set<Person> people = RdfObjectLoader.load(SELECT_PERSONS, Person.class, model);
        assertThat(people).as("4 people should be loaded").hasSize(4);
    }

    @Test
    void personLoader_givenPersonSelector_shouldLoadFourPeopleOneWithAddress()
            throws RDFParseException, UnsupportedRDFormatException {

        Set<Person> people = RdfObjectLoader.load(SELECT_PERSONS, Person.class, model);
        int peopleWithAddr =
                (int) people.stream().filter(p -> p.getAddress() != null).count();

        assertThat(peopleWithAddr).as("1 person with address should be loaded").isEqualTo(1);
    }

    @Test
    void addressLoader_givenAddressSelector_shouldLoadOneAddress()
            throws RDFParseException, UnsupportedRDFormatException {

        Set<PostalAddress> addresses = RdfObjectLoader.load(SELECT_ADDRESSES, PostalAddress.class, model);
        assertThat(addresses).as("1 address should be loaded").hasSize(1);
    }

    @Test
    void personLoader_givenAllResourcesSelector_shouldLoadEightPeople()
            throws RDFParseException, UnsupportedRDFormatException {

        Set<Person> people = RdfObjectLoader.load(SELECT_ALL_RESOURCES, Person.class, model);
        assertThat(people).as("").hasSize(8);
    }

    @Test
    void repoLoader_givenContextAndPersonFilter_shouldNotLoadPersonStamentsInOtherContexts() {
        Set<Person> people = RdfObjectLoader.load(SELECT_PERSONS, Person.class, repo, VF.createIRI(CONTEXT_C));

        assertThat(people).as("3 person resources should be created").hasSize(3);
    }

    @Test
    void repoLoader_givenQuery_shouldLoadStamentsCorrespondingToQuery() {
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

        Set<Person> people = RdfObjectLoader.load(SELECT_ALL_RESOURCES, Person.class, repo, sparqlQuery);

        assertThat(people).as("1 person resource should be created").hasSize(1);

        Person person = Iterables.getOnlyElement(people);

        assertThat(person.getName()).as("").isEqualTo("Manu Sporny");
        assertThat(person.getGender()).as("").isEqualTo("male");
        assertThat(person.getJobTitle()).as("").isNull();
        assertThat(person.getTelephone()).as("").isNull();
        assertThat(person.getEmail()).as("").isNull();
        assertThat(person.getColleagues()).as("").isEmpty();
    }

    @Test
    void addressLoader_givenAddressSelectorAndUpperCaseAdapter_shouldLoadAddressWithUppercaseLiterals()
            throws RDFParseException, UnsupportedRDFormatException {

        Set<PostalAddress> addresses = RdfObjectLoader.load(SELECT_ADDRESSES, PostalAddress.class, model, UPPERCASER);
        PostalAddress address = Iterables.getOnlyElement(addresses);

        assertThat(address.getStreetAddress()).as("").isEqualTo("1700 KRAFT DRIVE, SUITE 2408");
        assertThat(address.getAddressLocality()).as("").isEqualTo("BLACKSBURG");
        assertThat(address.getAddressRegion()).as("").isEqualTo("VA");
        assertThat(address.getPostalCode()).as("").isEqualTo("24060");
    }

    // TODO: PM: add test for populateCache
}
