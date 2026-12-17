package sentinel.testkit;

import java.util.Arrays;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Aserciones mínimas para el runner propio. */
public final class Check {
    private Check() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static void isTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void equal(Object expected, Object actual, String message) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(message + " | esperado=<" + abbreviate(expected) + "> obtenido=<" + abbreviate(actual) + ">");
        }
    }

    public static void bytesEqual(byte[] expected, byte[] actual, String message) {
        if (!Arrays.equals(expected, actual)) {
            throw new AssertionError(message + " | longitudes " + expected.length + " vs "
                    + (actual == null ? "null" : actual.length));
        }
    }

    /** Verifica que se lance una excepción del tipo indicado y la devuelve. */
    public static <T extends Throwable> T throwsType(Class<T> type, ThrowingRunnable body, String message) {
        try {
            body.run();
        } catch (Throwable t) {
            if (type.isInstance(t)) {
                return type.cast(t);
            }
            throw new AssertionError(message + " | se esperaba " + type.getSimpleName()
                    + " pero se obtuvo " + t.getClass().getSimpleName() + ": " + t.getMessage(), t);
        }
        throw new AssertionError(message + " | se esperaba " + type.getSimpleName() + " y no se lanzó nada");
    }

    /** Espera activa acotada: útil para observar estado actualizado por otros hilos. */
    public static void eventually(BooleanSupplier condition, long timeoutMs, String message) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError(message + " (no se cumplió en " + timeoutMs + " ms)");
        }
    }

    private static String abbreviate(Object o) {
        String s = String.valueOf(o);
        return s.length() > 120 ? s.substring(0, 120) + "...(" + s.length() + " chars)" : s;
    }
}
