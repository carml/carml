package io.carml.util;

import java.io.Serial;

public class RdfLexicalFormException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 2764311104845227712L;

    public RdfLexicalFormException(String message) {
        super(message);
    }

    public RdfLexicalFormException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
