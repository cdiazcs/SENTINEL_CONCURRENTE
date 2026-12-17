package sentinel.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32C;

/**
 * Formato binario de un registro del WAL (versión 1, big-endian):
 *
 * <pre>
 *  0  u32  magic 0x53574C31 ("SWL1")
 *  4  u8   versión del formato = 1
 *  5  u8   tipo (1 EVENT, 2 NO_OP, 3 COMMAND)
 *  6  u16  reservado = 0
 *  8  u32  longitud del cuerpo (B)
 * 12  cuerpo: u64 index, u64 epoch, u16+opId, u16+rid (0 = sin rid), u32+meta, u32+payload
 * 12+B u32 CRC32C de los bytes [4, 12+B)
 * </pre>
 */
public final class LogCodec {
    public static final int MAGIC = 0x53574C31;
    public static final int FORMAT_VERSION = 1;
    public static final int HEADER_BYTES = 12;
    public static final int TRAILER_BYTES = 4;
    public static final int MIN_BODY = 8 + 8 + 2 + 1 + 2 + 4 + 4;
    public static final int MAX_BODY = 1 << 20;

    private LogCodec() {
    }

    /** Serializa una entrada con índice ya asignado. */
    public static ByteBuffer encode(LogEntry e) {
        byte[] op = e.opId().getBytes(StandardCharsets.US_ASCII);
        byte[] rid = e.rid() == null ? new byte[0] : e.rid().getBytes(StandardCharsets.US_ASCII);
        int body = 8 + 8 + 2 + op.length + 2 + rid.length + 4 + e.metaLength() + 4 + e.payloadLength();
        if (body > MAX_BODY) {
            throw new IllegalArgumentException("registro demasiado grande: " + body);
        }
        ByteBuffer b = ByteBuffer.allocate(HEADER_BYTES + body + TRAILER_BYTES);
        b.putInt(MAGIC).put((byte) FORMAT_VERSION).put((byte) e.kind().code).putShort((short) 0).putInt(body);
        b.putLong(e.index()).putLong(e.epoch());
        b.putShort((short) op.length).put(op);
        b.putShort((short) rid.length).put(rid);
        b.putInt(e.metaLength()).put(e.rawMeta());
        b.putInt(e.payloadLength()).put(e.rawPayload());
        // El CRC cubre todo menos el magic, así detectamos cualquier bit cambiado.
        CRC32C crc = new CRC32C();
        crc.update(b.array(), 4, HEADER_BYTES - 4 + body);
        b.putInt((int) crc.getValue());
        b.flip();
        return b;
    }

    /** Resultado de leer un registro: una entrada válida o el motivo por el que no se pudo leer. */
    public record Decoded(LogEntry entry, long nextOffset, Problem problem, String detail) {
        static Decoded ok(LogEntry e, long next) {
            return new Decoded(e, next, null, null);
        }

        static Decoded bad(Problem p, String detail) {
            return new Decoded(null, -1, p, detail);
        }
    }

    /** TORN: el archivo termina a mitad de un registro. CORRUPT: los bytes no forman un registro válido. */
    public enum Problem { TORN, CORRUPT }

    /** Lee el registro que empieza en offset; expectedIndex es el índice que debería tener. */
    public static Decoded read(FileChannel ch, long offset, long fileSize, long expectedIndex) throws IOException {
        long remaining = fileSize - offset;
        if (remaining < HEADER_BYTES) {
            return Decoded.bad(Problem.TORN, "cabecera incompleta (" + remaining + " bytes)");
        }
        ByteBuffer h = ByteBuffer.allocate(HEADER_BYTES);
        readFully(ch, h, offset);
        h.flip();
        int magic = h.getInt();
        int version = h.get() & 0xFF;
        int kindCode = h.get() & 0xFF;
        int reserved = h.getShort() & 0xFFFF;
        long body = h.getInt() & 0xFFFFFFFFL;
        if (magic != MAGIC) {
            return Decoded.bad(Problem.CORRUPT, String.format("magic inválido 0x%08X", magic));
        }
        if (version != FORMAT_VERSION || reserved != 0) {
            return Decoded.bad(Problem.CORRUPT, "versión de formato no soportada: " + version);
        }
        if (body < MIN_BODY || body > MAX_BODY) {
            return Decoded.bad(Problem.CORRUPT, "longitud de cuerpo inválida: " + body);
        }
        if (remaining < HEADER_BYTES + body + TRAILER_BYTES) {
            return Decoded.bad(Problem.TORN, "registro incompleto: faltan "
                    + (HEADER_BYTES + body + TRAILER_BYTES - remaining) + " bytes");
        }
        ByteBuffer rest = ByteBuffer.allocate((int) body + TRAILER_BYTES);
        readFully(ch, rest, offset + HEADER_BYTES);
        return parse(h.array(), rest.array(), (int) body, kindCode, expectedIndex, offset + HEADER_BYTES + body + TRAILER_BYTES);
    }

    // Decodifica un registro completo recibido por red (por ejemplo en AppendEntries) y verifica su CRC.
    public static Decoded decode(byte[] record, long expectedIndex) {
        if (record.length < HEADER_BYTES + MIN_BODY + TRAILER_BYTES) {
            return Decoded.bad(Problem.CORRUPT, "registro demasiado corto: " + record.length);
        }
        ByteBuffer h = ByteBuffer.wrap(record, 0, HEADER_BYTES);
        int magic = h.getInt();
        int version = h.get() & 0xFF;
        int kindCode = h.get() & 0xFF;
        int reserved = h.getShort() & 0xFFFF;
        long body = h.getInt() & 0xFFFFFFFFL;
        if (magic != MAGIC || version != FORMAT_VERSION || reserved != 0) {
            return Decoded.bad(Problem.CORRUPT, "cabecera de registro inválida");
        }
        if (body < MIN_BODY || body > MAX_BODY || record.length != HEADER_BYTES + body + TRAILER_BYTES) {
            return Decoded.bad(Problem.CORRUPT, "longitud de registro inválida: " + body);
        }
        byte[] header = java.util.Arrays.copyOfRange(record, 0, HEADER_BYTES);
        byte[] rest = java.util.Arrays.copyOfRange(record, HEADER_BYTES, record.length);
        return parse(header, rest, (int) body, kindCode, expectedIndex, record.length);
    }

    // Verifica el CRC y arma la entrada a partir de la cabecera y el resto del registro.
    private static Decoded parse(byte[] header, byte[] restBytes, int body, int kindCode, long expectedIndex, long next) {
        ByteBuffer rest = ByteBuffer.wrap(restBytes);
        CRC32C crc = new CRC32C();
        crc.update(header, 4, HEADER_BYTES - 4);
        crc.update(restBytes, 0, body);
        int stored = ByteBuffer.wrap(restBytes, body, 4).getInt();
        if (stored != (int) crc.getValue()) {
            return Decoded.bad(Problem.CORRUPT, "CRC32C no coincide");
        }
        LogEntry.Kind kind = LogEntry.Kind.fromCode(kindCode);
        if (kind == null) {
            return Decoded.bad(Problem.CORRUPT, "tipo de registro desconocido: " + kindCode);
        }
        try {
            long index = rest.getLong();
            long epoch = rest.getLong();
            String op = ascii(rest, rest.getShort() & 0xFFFF, body);
            int ridLen = rest.getShort() & 0xFFFF;
            String rid = ridLen == 0 ? null : ascii(rest, ridLen, body);
            byte[] meta = bytes(rest, rest.getInt(), body);
            byte[] payload = bytes(rest, rest.getInt(), body);
            if (rest.position() != body) {
                return Decoded.bad(Problem.CORRUPT, "longitudes internas incoherentes");
            }
            if (index != expectedIndex) {
                return Decoded.bad(Problem.CORRUPT, "índice " + index + " fuera de orden; se esperaba " + expectedIndex);
            }
            return Decoded.ok(new LogEntry(index, kind, epoch, op, rid, meta, payload), next);
        } catch (RuntimeException e) {
            return Decoded.bad(Problem.CORRUPT, "cuerpo inválido: " + e.getMessage());
        }
    }

    private static String ascii(ByteBuffer b, int len, long body) {
        return new String(bytes(b, len, body), StandardCharsets.US_ASCII);
    }

    private static byte[] bytes(ByteBuffer b, int len, long body) {
        if (len < 0 || b.position() + (long) len > body) {
            throw new IllegalArgumentException("campo fuera del cuerpo");
        }
        byte[] out = new byte[len];
        b.get(out);
        return out;
    }

    // Repetimos la lectura hasta llenar el búfer: read() puede devolver menos bytes de los pedidos.
    static void readFully(FileChannel ch, ByteBuffer dst, long position) throws IOException {
        long pos = position;
        while (dst.hasRemaining()) {
            int n = ch.read(dst, pos);
            if (n < 0) {
                throw new IOException("fin de archivo inesperado en " + pos);
            }
            pos += n;
        }
    }

    // Igual para escribir: write() puede escribir solo una parte.
    static void writeFully(FileChannel ch, ByteBuffer src, long position) throws IOException {
        long pos = position;
        while (src.hasRemaining()) {
            pos += ch.write(src, pos);
        }
    }
}
