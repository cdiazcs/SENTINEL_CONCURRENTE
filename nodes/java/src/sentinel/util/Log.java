package sentinel.util;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/**
 * Registro mínimo en stderr, sin dependencias. Cada línea incluye hora, nivel,
 * hilo y componente, lo que permite seguir el comportamiento concurrente.
 *
 * <p>{@code PrintStream.println} ya está sincronizado internamente, así que
 * las líneas de distintos hilos no se mezclan.
 */
public final class Log {
    public enum Level { DEBUG, INFO, WARN, ERROR, OFF }

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static volatile Level threshold = Level.INFO;

    private final String component;

    private Log(String component) {
        this.component = component;
    }

    public static Log get(String component) {
        return new Log(component);
    }

    public static void setLevel(Level level) {
        threshold = level;
    }

    public static Level parseLevel(String text) {
        try {
            return Level.valueOf(text.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Nivel de log inválido: " + text
                    + " (DEBUG, INFO, WARN, ERROR, OFF)");
        }
    }

    public void debug(String message) { write(Level.DEBUG, message); }
    public void info(String message) { write(Level.INFO, message); }
    public void warn(String message) { write(Level.WARN, message); }
    public void error(String message) { write(Level.ERROR, message); }

    public boolean isDebugEnabled() {
        return threshold.ordinal() <= Level.DEBUG.ordinal();
    }

    private void write(Level level, String message) {
        if (level.ordinal() < threshold.ordinal()) {
            return;
        }
        System.err.println(LocalTime.now().format(TIME) + " " + level + " ["
                + Thread.currentThread().getName() + "] " + component + ": " + message);
    }
}
