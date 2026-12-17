package sentinel.consensus.multipaxos;

import sentinel.protocol.v2.Grammar;

// Ballot de Paxos: (contador, nodo). Orden total y único porque cada nodo solo usa su propio id.
// Se escribe como "contador.nodo", por ejemplo "7.p2". ZERO es menor que cualquier ballot real.
public record Ballot(long counter, String node) implements Comparable<Ballot> {
    public static final Ballot ZERO = new Ballot(0, "-");

    public Ballot {
        if (counter < 0) {
            throw new IllegalArgumentException("contador de ballot negativo");
        }
        if (counter == 0 ? !node.equals("-") : !Grammar.isId(node)) {
            throw new IllegalArgumentException("nodo de ballot inválido: " + node);
        }
    }

    @Override
    public int compareTo(Ballot o) {
        // Primero el contador y, si empatan, el id del nodo: dos nodos nunca generan el mismo ballot.
        int c = Long.compare(counter, o.counter);
        return c != 0 ? c : node.compareTo(o.node);
    }

    public boolean greaterThan(Ballot o) {
        return compareTo(o) > 0;
    }

    public boolean atLeast(Ballot o) {
        return compareTo(o) >= 0;
    }

    public boolean isZero() {
        return counter == 0;
    }

    // Siguiente ballot propio por encima de todo lo visto; addExact evita un desborde silencioso.
    public static Ballot nextAbove(Ballot seen, long ownCounter, String self) {
        return new Ballot(Math.addExact(Math.max(seen.counter, ownCounter), 1), self);
    }

    public String wire() {
        return counter + "." + node;
    }

    @Override
    public String toString() {
        return wire();
    }

    public static Ballot parse(String s) {
        int dot = s.indexOf('.');
        if (dot <= 0) {
            throw new IllegalArgumentException("ballot inválido: " + s);
        }
        long c = Grammar.parseUnsigned(s.substring(0, dot), 0, Long.MAX_VALUE);
        if (c < 0) {
            throw new IllegalArgumentException("contador de ballot inválido: " + s);
        }
        return new Ballot(c, s.substring(dot + 1));
    }
}
