package sentinel.protocol.v2;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;
import sentinel.interop.InteropTest;
import sentinel.testkit.Check;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;
import sentinel.transport.FrameCodec;

/**
 * P-28: los archivos comunes de common/test-vectors/v02-draft/ se verifican por dos
 * implementaciones distintas (Java y el oráculo Python oracle_v02.py) y se comprueba que
 * son reproducibles con el generador.
 */
public final class VectorConformanceTest {
    private VectorConformanceTest() {
    }

    static final Path DIR = Vectors.DEFAULT_DIR;

    static List<String[]> rows(String file) throws Exception {
        List<String[]> out = new ArrayList<>();
        for (String line : Files.readString(DIR.resolve(file), StandardCharsets.UTF_8).split("\n", -1)) {
            if (line.endsWith("\r")) {
                line = line.substring(0, line.length() - 1); // checkout con CRLF en Windows
            }
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            out.add(line.split("\t", -1));
        }
        return out;
    }

    static String unhex(String h) {
        return h.equals("-") ? "" : new String(HexFormat.of().parseHex(h), StandardCharsets.UTF_8);
    }

    static Map<String, String> fieldsCol(String col) {
        TreeMap<String, String> m = new TreeMap<>();
        if (!col.equals("-")) {
            for (String item : col.split(",")) {
                int i = item.indexOf(':');
                m.put(item.substring(0, i), unhex(item.substring(i + 1)));
            }
        }
        return m;
    }

    public static void register(TestRunner t) {
        t.suite("vectores-v2");

        t.add("P-28a", "Test vectors: la implementación Java cumple todos los archivos comunes", () -> {
            int n = 0;
            for (String[] r : rows("percent-valid.tsv")) {
                String text = unhex(r[1]);
                Check.equal(r[2], Grammar.percentEncode(text), r[0] + " encode");
                Check.equal(text, Grammar.percentDecode(r[2]), r[0] + " decode");
                n++;
            }
            for (String[] r : rows("percent-invalid.tsv")) {
                String v = unhex(r[1]);
                ProtocolException e = Check.throwsType(ProtocolException.class, () -> Grammar.percentDecode(v), r[0]);
                Check.equal(ErrorCode.valueOf(r[2]), e.code(), r[0]);
                n++;
            }
            for (String[] r : rows("envelope-valid.tsv")) {
                Envelope e = ProtocolCodec.decode(r[1]);
                Check.equal(r[3], e.type().wireName(), r[0] + " type");
                Check.equal(r[4].equals("-") ? null : r[4], e.requestId(), r[0] + " rid");
                Check.equal(r[5], e.senderId(), r[0] + " sid");
                Check.equal(fieldsCol(r[6]), new TreeMap<>(e.fields()), r[0] + " campos");
                Check.equal(r[1], ProtocolCodec.encode(e), r[0] + " re-codificación");
                Check.equal(r[2], HexFormat.of().formatHex(FrameCodec.encode(FrameCodec.encodeUtf8(r[1]))), r[0] + " trama");
                n++;
            }
            for (String[] r : rows("envelope-invalid.tsv")) {
                String body = unhex(r[1]);
                ProtocolException e = Check.throwsType(ProtocolException.class, () -> ProtocolCodec.decode(body), r[0]);
                Check.equal(ErrorCode.valueOf(r[2]), e.code(), r[0] + " (" + e.getMessage() + ")");
                Check.equal(r[3].equals("-") ? null : r[3], e.requestId(), r[0] + " rid recuperable");
                n++;
            }
            for (String[] r : rows("event-valid.tsv")) {
                SyntheticEvent ev = EventCodec.decode(r[1]);
                Check.equal(r[2], ev.sha256(), r[0] + " sha256");
                Check.equal(new SyntheticEvent(r[3], r[4], Long.parseLong(r[5]), r[6], Integer.parseInt(r[7]),
                        new TreeMap<>(fieldsCol(r[8]))), ev, r[0] + " campos");
                Check.equal(r[1], ev.canonical(), r[0] + " canónico");
                n++;
            }
            for (String[] r : rows("event-invalid.tsv")) {
                String text = unhex(r[1]);
                ProtocolException e = Check.throwsType(ProtocolException.class, () -> EventCodec.decode(text), r[0]);
                Check.equal(ErrorCode.valueOf(r[2]), e.code(), r[0] + " (" + e.getMessage() + ")");
                n++;
            }
            for (String[] r : rows("correlation.tsv")) {
                Check.equal(V2Client.Correlation.valueOf(r[3]),
                        V2Client.correlate(ProtocolCodec.decode(r[1]), r[2]).correlation(), r[0]);
                n++;
            }
            Check.isTrue(n >= 140, "casos verificados: " + n);
        });

        t.add("P-28b", "Test vectors: los archivos del repositorio son reproducibles con el generador", () -> {
            for (Map.Entry<String, String> f : Vectors.render().entrySet()) {
                Path p = DIR.resolve(f.getKey());
                Check.isTrue(Files.exists(p), "falta " + p);
                String onDisk = Files.readString(p, StandardCharsets.UTF_8).replace("\r\n", "\n");
                Check.isTrue(onDisk.equals(f.getValue()), f.getKey() + " difiere del generador: regenere con "
                        + "sentinel.protocol.v2.Vectors y revise el diff");
            }
        });

        t.add("P-28c", "Test vectors: oráculo Python independiente coincide (y detecta una alteración)", 60_000, () -> {
            String py = InteropTest.python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible en PATH: ejecutar oracle_v02.py manualmente");
            }
            Procs.Result ok = Procs.run("p28-oracle", 30_000,
                    List.of(py, "-I", DIR.resolve("oracle_v02.py").toString(), DIR.toString()));
            Check.isTrue(ok.finished() && ok.exitCode() == 0 && ok.output().contains("0 discrepancias -> OK"),
                    "oráculo sobre los vectores: " + ok.output());
            // Control negativo: una copia con UN código alterado debe fallar.
            Path copy = Path.of("build", "test-tmp", "vectors-mutated-" + Procs.platformTag());
            Files.createDirectories(copy);
            for (String f : List.of("percent-valid.tsv", "percent-invalid.tsv", "envelope-valid.tsv",
                    "envelope-invalid.tsv", "event-valid.tsv", "event-invalid.tsv", "correlation.tsv")) {
                String content = Files.readString(DIR.resolve(f), StandardCharsets.UTF_8);
                if (f.equals("event-invalid.tsv")) {
                    content = content.replaceFirst("\tDUPLICATE_FIELD", "\tNON_CANONICAL");
                }
                Files.writeString(copy.resolve(f), content, StandardCharsets.UTF_8);
            }
            Procs.Result bad = Procs.run("p28-oracle-mutated", 30_000,
                    List.of(py, "-I", DIR.resolve("oracle_v02.py").toString(), copy.toString()));
            Check.isTrue(bad.finished() && bad.exitCode() == 1 && bad.output().contains("DISCREPANCIA evi-dup"),
                    "el oráculo debe detectar la alteración: " + bad.output());
        });
    }
}
