package sentinel.transport;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import sentinel.testkit.Check;
import sentinel.testkit.TestRunner;

/** Pruebas unitarias del framing, sin red: entradas controladas byte a byte. */
public final class FrameCodecTest {
    private FrameCodecTest() {
    }

    /** InputStream que entrega como máximo 1 byte por read(): simula fragmentación TCP extrema. */
    static InputStream oneByteAtATime(byte[] data) {
        return new ByteArrayInputStream(data) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(1, len));
            }
        };
    }

    static byte[] header(long length) {
        return new byte[] {(byte) (length >>> 24), (byte) (length >>> 16), (byte) (length >>> 8), (byte) length};
    }

    static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] p : parts) {
            out.writeBytes(p);
        }
        return out.toByteArray();
    }

    public static void register(TestRunner t) {
        t.suite("codec");

        t.add("U-01", "PING se codifica como 00 00 00 04 50 49 4e 47", () -> {
            byte[] frame = FrameCodec.encode("PING".getBytes(StandardCharsets.US_ASCII));
            Check.bytesEqual(new byte[] {0, 0, 0, 4, 0x50, 0x49, 0x4e, 0x47}, frame, "ejemplo de PROTOCOL.md");
        });

        t.add("U-02", "Ida y vuelta UTF-8 (ñ, 日本, emoji)", () -> {
            String msg = "ECHO Hola UNI ñ 日本 😀";
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            FrameCodec.writeMessage(out, msg);
            Check.equal(msg, FrameCodec.readMessage(new ByteArrayInputStream(out.toByteArray())), "mensaje");
        });

        t.add("U-03", "Cabecera y cuerpo fragmentados de a 1 byte", () -> {
            byte[] body = "ECHO fragmentado".getBytes(StandardCharsets.UTF_8);
            byte[] data = concat(header(body.length), body);
            Check.bytesEqual(body, FrameCodec.readFrame(oneByteAtATime(data)), "cuerpo reconstruido");
        });

        t.add("U-04", "Varias tramas consecutivas en un mismo flujo", () -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            FrameCodec.writeMessage(out, "PING");
            FrameCodec.writeMessage(out, "ECHO a");
            FrameCodec.writeMessage(out, "X");
            InputStream in = oneByteAtATime(out.toByteArray());
            Check.equal("PING", FrameCodec.readMessage(in), "1ra");
            Check.equal("ECHO a", FrameCodec.readMessage(in), "2da");
            Check.equal("X", FrameCodec.readMessage(in), "3ra");
            Check.equal(null, FrameCodec.readMessage(in), "fin limpio");
        });

        t.add("U-05", "Trama de exactamente 65536 bytes es válida", () -> {
            byte[] body = new byte[65536];
            java.util.Arrays.fill(body, (byte) 'a');
            byte[] frame = FrameCodec.encode(body);
            Check.equal(65540, frame.length, "longitud total");
            Check.bytesEqual(body, FrameCodec.readFrame(new ByteArrayInputStream(frame)), "cuerpo");
        });

        t.add("U-06", "Longitud 0 y 65537 rechazadas al leer y al escribir", () -> {
            Check.throwsType(FrameException.class,
                    () -> FrameCodec.readFrame(new ByteArrayInputStream(header(0))), "leer longitud 0");
            Check.throwsType(FrameException.class,
                    () -> FrameCodec.readFrame(new ByteArrayInputStream(header(65537))), "leer 65537");
            Check.throwsType(FrameException.class, () -> FrameCodec.encode(new byte[0]), "escribir vacío");
            Check.throwsType(FrameException.class, () -> FrameCodec.encode(new byte[65537]), "escribir 65537");
        });

        t.add("U-07", "Cabecera unsigned: 0x80000000 y 0xFFFFFFFF no se leen como negativos", () -> {
            Check.equal(0x80000000L, FrameCodec.parseLength(header(0x80000000L)), "0x80000000 como unsigned");
            Check.equal(0xFFFFFFFFL, FrameCodec.parseLength(header(0xFFFFFFFFL)), "0xFFFFFFFF como unsigned");
            FrameException e = Check.throwsType(FrameException.class,
                    () -> FrameCodec.readFrame(new ByteArrayInputStream(header(0xFFFFFFFFL))), "rechazo");
            Check.isTrue(e.getMessage().contains("4294967295"), "el mensaje muestra el valor unsigned: " + e.getMessage());
        });

        t.add("U-08", "UTF-8 inválido detectado (C3 28, surrogate ED A0 80, FF)", () -> {
            for (byte[] bad : new byte[][] {{(byte) 0xC3, 0x28}, {(byte) 0xED, (byte) 0xA0, (byte) 0x80}, {(byte) 0xFF}}) {
                Check.throwsType(FrameException.class, () -> FrameCodec.decodeUtf8(bad), "debe rechazar");
            }
            Check.throwsType(FrameException.class, () -> FrameCodec.encodeUtf8("ECHO \uD800"), "surrogate suelto al codificar");
        });

        t.add("U-09", "EOF a mitad de cabecera y a mitad de cuerpo -> EOFException", () -> {
            Check.throwsType(EOFException.class,
                    () -> FrameCodec.readFrame(new ByteArrayInputStream(new byte[] {0, 0})), "cabecera truncada");
            byte[] truncated = concat(header(10), "abc".getBytes(StandardCharsets.US_ASCII));
            Check.throwsType(EOFException.class,
                    () -> FrameCodec.readFrame(new ByteArrayInputStream(truncated)), "cuerpo truncado");
        });

        t.add("U-10", "Flujo vacío -> null (cierre limpio entre tramas)", () ->
                Check.equal(null, FrameCodec.readFrame(new ByteArrayInputStream(new byte[0])), "null"));
    }
}
