package sentinel.transport;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Límite explícito de conexiones simultáneas, implementado con un {@link Semaphore}.
 *
 * <p>Cada conexión aceptada adquiere un permiso <b>sin bloquear</b>
 * ({@code tryAcquire}): si no hay permisos, la conexión se rechaza de inmediato
 * en lugar de acumularse. El permiso se devuelve exactamente una vez cuando la
 * conexión termina (lo garantiza {@link ConnectionHandler#close()}).
 *
 * <p>Thread-safe: el semáforo y los contadores atómicos no requieren bloqueos adicionales.
 */
public final class ConnectionLimiter {
    private final int maxConnections;
    private final Semaphore permits;
    private final AtomicLong rejected = new AtomicLong();

    public ConnectionLimiter(int maxConnections) {
        if (maxConnections < 1) {
            throw new IllegalArgumentException("maxConnections debe ser >= 1");
        }
        this.maxConnections = maxConnections;
        this.permits = new Semaphore(maxConnections);
    }

    /** @return {@code true} si la conexión puede atenderse; {@code false} si se superó el límite. */
    public boolean tryAcquire() {
        boolean ok = permits.tryAcquire();
        if (!ok) {
            rejected.incrementAndGet();
        }
        return ok;
    }

    /** Devuelve un permiso. Debe llamarse una sola vez por cada {@code tryAcquire} exitoso. */
    public void release() {
        permits.release();
    }

    public int maxConnections() {
        return maxConnections;
    }

    public int inUse() {
        return maxConnections - permits.availablePermits();
    }

    public long rejectedCount() {
        return rejected.get();
    }
}
