package io.carml.logicalview.duckdb;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/** Records the SQL a connection is asked to run, so a test can assert what was <em>not</em> run. */
final class SqlRecorder {

    private final List<String> executed = new ArrayList<>();

    private final List<String> accessors = new ArrayList<>();

    private Long copyAnswer;

    List<String> executed() {
        return List.copyOf(executed);
    }

    /** The {@code Statement} method each recorded statement was run through. */
    List<String> accessors() {
        return List.copyOf(accessors);
    }

    Connection wrap(Connection delegate) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, connectionHandler(delegate));
    }

    private InvocationHandler connectionHandler(Connection delegate) {
        return (proxy, method, args) -> {
            var result = invoke(delegate, method, args);
            if (result instanceof Statement statement) {
                return Proxy.newProxyInstance(
                        Statement.class.getClassLoader(),
                        new Class<?>[] {Statement.class},
                        statementHandler(statement));
            }
            return result;
        };
    }

    private InvocationHandler statementHandler(Statement delegate) {
        return (proxy, method, args) -> {
            if (method.getName().startsWith("execute") && args != null && args[0] instanceof String sql) {
                executed.add(sql);
                accessors.add(method.getName());
                if (copyAnswer != null && sql.startsWith("COPY (")) {
                    invoke(delegate, method, args);
                    return copyAnswer;
                }
            }
            return invoke(delegate, method, args);
        };
    }

    /** Makes the COPY report this instead of its real count, to stand in for a driver that cannot. */
    SqlRecorder answeringCopyWith(long answer) {
        this.copyAnswer = answer;
        return this;
    }

    private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
