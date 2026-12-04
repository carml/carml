package org.jsfr.json;

import static java.nio.charset.StandardCharsets.UTF_8;

import org.jsfr.json.provider.JacksonProvider;

/**
 * A JsonSurfer context that matches the root path for each top-level JSON value. JsonSurfer itself
 * matches the root path only for the first top-level value. Thus iterator {@code $} gives only the
 * first record of a newline-delimited JSON (NDJSON) stream.
 *
 * <p>This class is in the JsonSurfer package because the {@link SurfingContext} constructor is not
 * public. It depends on internal behaviour of JsonSurfer 1.6.5: {@link #startJSON()} resets the
 * position and matches the root bindings again. The NDJSON tests in {@code JsonPathResolverTest}
 * fail if a JsonSurfer upgrade changes this.
 */
public final class MultiValueSurfingContext extends SurfingContext {

    private int depth;

    private boolean topLevelValueSeen;

    private MultiValueSurfingContext(SurfingConfiguration config) {
        super(config);
    }

    /** Creates a non-blocking Jackson parser that matches the bindings in each top-level value. */
    public static NonBlockingParser createNonBlockingParser(SurfingConfiguration config) {
        if (config.getJsonProvider() == null) {
            config.setJsonProvider(JacksonProvider.INSTANCE);
        }
        if (config.getErrorHandlingStrategy() == null) {
            config.setErrorHandlingStrategy(new DefaultErrorHandlingStrategy());
        }
        if (config.getParserCharset() == null) {
            config.setParserCharset(UTF_8);
        }
        return JacksonParser.INSTANCE.createNonBlockingParser(new MultiValueSurfingContext(config));
    }

    @Override
    public boolean startObject() {
        if (shouldBreak()) {
            return false;
        }
        startTopLevelValue();
        depth++;
        return super.startObject();
    }

    @Override
    public boolean endObject() {
        if (shouldBreak()) {
            return false;
        }
        depth--;
        return super.endObject();
    }

    @Override
    public boolean startArray() {
        if (shouldBreak()) {
            return false;
        }
        startTopLevelValue();
        depth++;
        return super.startArray();
    }

    @Override
    public boolean endArray() {
        if (shouldBreak()) {
            return false;
        }
        depth--;
        return super.endArray();
    }

    private void startTopLevelValue() {
        if (depth > 0) {
            return;
        }
        // The parser calls startJSON before the first value. Call it again for each next object or
        // array. A top-level scalar is not a record, and the root match stays open for the next value.
        if (topLevelValueSeen) {
            startJSON();
        }
        topLevelValueSeen = true;
    }
}
