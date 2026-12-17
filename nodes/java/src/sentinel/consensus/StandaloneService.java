package sentinel.consensus;

import java.util.Map;

import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;

/**
 * Modo sin consenso del nodo normal: no guarda, no vota, no confirma. SUBMIT_EVENT y GET_EVENTS responden
 * NOT_IMPLEMENTED para no hacer creer que existe un registro distribuido.
 */
public final class StandaloneService implements ConsensusService {
    @Override
    public String algorithm() {
        return "none";
    }

    @Override
    public String role() {
        return "standalone";
    }

    @Override
    public String leaderId() {
        return null;
    }

    @Override
    public long term() {
        return -1;
    }

    @Override
    public SubmitResult submit(SyntheticEvent event, String rid) {
        return new NotImplemented("evento válido pero no registrado: este nodo no ejecuta consenso");
    }

    @Override
    public Envelope events(Envelope request, String nodeId, long from, int limit) {
        return null;
    }

    @Override
    public Map<String, Long> metrics() {
        return Map.of();
    }
}
