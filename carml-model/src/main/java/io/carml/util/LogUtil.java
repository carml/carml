package io.carml.util;

import io.carml.model.Resource;
import java.util.Collection;
import java.util.stream.Collectors;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;

@Slf4j
@UtilityClass
public class LogUtil {

    private static final String UNKNOWN_RESOURCE = "<unknown>";

    /**
     * Formats {@code resource} for log output. IRI resources render as {@code <iri>}; blank-node
     * resources render as a multi-line Turtle description rooted at the resource itself, which
     * also supplies the context for resolving surrounding triples.
     *
     * <p>Use this whenever a {@link Resource} (TriplesMap, LogicalView, SubjectMap, …) is
     * communicated in a log message, so rendering stays consistent across the engine.
     *
     * @param resource the resource to format; doubles as the ancestor for blank-node context
     * @return a single-line representation for IRI resources, multi-line Turtle for blank-node resources
     */
    public static String log(Resource resource) {
        return log(resource, resource);
    }

    /**
     * Formats a collection of resources for log output by joining each rendered entry with a
     * comma followed by a newline. IRI entries stay on their own line; blank-node entries expand
     * into their multi-line Turtle blocks.
     *
     * @param resources resources to format; iteration order is preserved
     * @return the joined log representation
     */
    public static String log(Collection<? extends Resource> resources) {
        return resources.stream().map(LogUtil::log).collect(Collectors.joining(String.format(",%n")));
    }

    /**
     * Formats {@code resource} for log output using {@code ancestor} as the RDF context for
     * blank-node description. Use this overload when {@code resource} is an anonymous member of a
     * larger structure (e.g. a SubjectMap nested under its TriplesMap) so the surrounding RDF can
     * be rendered around it.
     *
     * @param ancestor the resource whose {@code asRdf()} model provides surrounding triples
     * @param resource the resource to format
     * @return the rendered representation
     */
    public static String log(Resource ancestor, Resource resource) {
        return format(ancestor, resource, false);
    }

    /**
     * Formats a collection of resources for inclusion in an exception message. Equivalent to
     * {@link #log(Collection)} but additionally marks each blank-node entry with a
     * {@code :causedException} predicate so the offending node is visually identifiable in the
     * rendered Turtle.
     *
     * @param resources resources to format; iteration order is preserved
     * @return the joined exception-context representation
     */
    public static String exception(Collection<? extends Resource> resources) {
        return resources.stream().map(LogUtil::exception).collect(Collectors.joining(String.format(",%n")));
    }

    /**
     * Formats {@code resource} for inclusion in an exception message. Behaves like
     * {@link #log(Resource)} but adds a {@code :causedException} marker triple in the rendered
     * Turtle for blank-node resources, making it obvious which node triggered the failure.
     *
     * @param resource the resource to format; doubles as the ancestor for blank-node context
     * @return the rendered exception-context representation
     */
    public static String exception(Resource resource) {
        return exception(resource, resource);
    }

    /**
     * Formats {@code resource} for inclusion in an exception message using {@code ancestor} as
     * the RDF context. Same intent as {@link #log(Resource, Resource)} but emits the
     * {@code :causedException} marker on the offending blank node.
     *
     * @param ancestor the resource whose {@code asRdf()} model provides surrounding triples
     * @param resource the resource to format
     * @return the rendered exception-context representation
     */
    public static String exception(Resource ancestor, Resource resource) {
        return format(ancestor, resource, true);
    }

    /**
     * Formats {@code resource} for log output, falling back gracefully when the underlying RDF
     * representation is unavailable (e.g. test doubles that only stub {@code getResourceName()}).
     */
    private static String format(Resource ancestor, Resource resource, boolean causedException) {
        var rdfResource = resource.getAsResource();
        if (rdfResource == null) {
            LOG.warn(
                    "Resource implementation {} returned null from getAsResource(); "
                            + "falling back to getResourceName(). Fix the implementation to populate its RDF representation.",
                    resource.getClass().getName());
            var name = resource.getResourceName();
            return name != null ? name : UNKNOWN_RESOURCE;
        }
        var contextModel = ancestor.asRdf();
        if (contextModel == null) {
            LOG.warn(
                    "Resource implementation {} returned null from asRdf(); "
                            + "falling back to empty context model — surrounding RDF context will be missing from log output.",
                    ancestor.getClass().getName());
            contextModel = new LinkedHashModel();
        }
        return ModelSerializer.formatResourceForLog(
                contextModel, rdfResource, RmlNamespaces.RML_NAMESPACES, causedException);
    }
}
