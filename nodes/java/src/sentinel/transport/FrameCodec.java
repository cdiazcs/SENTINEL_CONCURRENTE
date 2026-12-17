package sentinel.transport;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Codificación y decodificación de tramas del protocolo TCP v0.1 (common/PROTOCOL.md).
 *
 * <pre>
 *  +--------+--------+--------+--------+------------------------------+
 *  |  longitud del cuerpo (uint32, big-endian) |  cuerpo UTF-8 (1..65536 bytes) |
 *  +--------+--------+--------+--------+------------------------------+
 * </pre>
 *
 * <p>TCP es un flujo de bytes: no conserva las fronteras entre mensajes. Un
 * {@code read()} puede devolver media cabecera o dos tramas juntas. Por eso aquí
 * siempre se lee <b>exactamente</b> la cantidad de bytes indicada, en un bucle.
 *
 * <p>Clase sin estado: todos los métodos son estáticos y seguros entre hilos.
 * El decodificador UTF-8 se crea en cada llamada porque {@code CharsetDecoder}
 * no es thread-safe.
 */
public final class FrameCodec {
    public static final int HEADER_BYTES = 4;
    public static final int MIN_BODY_BYTES = 1;
    public static final int MAX_BODY_BYTES = 65536;

    private FrameCodec() {
    }

    // ------------------------------------------------------------------ lectura

    /**
     * Lee una trama completa y devuelve su cuerpo.
     *
     * @return el cuerpo, o {@code null} si el otro extremo cerró la conexión
     *         limpiamente <i>entre</i> tramas (antes del primer byte de cabecera).
     * @throws EOFException   si la conexión se cerró a mitad de una trama.
     * @throws FrameException si la longitud está fuera de [1, 65536].
     * @throws java.net.SocketTimeoutException si vence el timeout de lectura del socket.
     */
    public static byte[] readFrame(InputStream in) throws IOException {
        int first = in.read();
        if (first < 0) {
            return null; // cierre limpio: no había ninguna trama en curso
        }
        byte[] rest = readExactly(in, HEADER_BYTES - 1, "cabecera");
        long length = ((long) first << 24)
                | ((rest[0] & 0xFFL) << 16)
                | ((rest[1] & 0xFFL) << 8)
                | (rest[2] & 0xFFL);
        validateLength(length);
        // Solo se reserva memoria DESPUÉS de validar: una cabecera maliciosa
        // (p. ej. 0xFFFFFFFF) no puede provocar una reserva de 4 GiB.
        return readExactly(in, (int) length, "cuerpo");
    }

    /** Lee y decodifica una trama como texto UTF-8 estricto. {@code null} si hubo cierre limpio. */
    public static String readMessage(InputStream in) throws IOException {
        byte[] body = readFrame(in);
        return body == null ? null : decodeUtf8(body);
    }

    /** Interpreta 4 bytes como entero sin signo big-endian (0 .. 4 294 967 295). */
    public static long parseLength(byte[] header) {
        if (header.length != HEADER_BYTES) {
            throw new IllegalArgumentException("La cabecera debe tener 4 bytes");
        }
        return ((header[0] & 0xFFL) << 24)
                | ((header[1] & 0xFFL) << 16)
                | ((header[2] & 0xFFL) << 8)
                | (header[3] & 0xFFL);
    }

    public static void validateLength(long length) throws FrameException {
        if (length < MIN_BODY_BYTES || length > MAX_BODY_BYTES) {
            throw new FrameException("Longitud de trama inválida: " + length
                    + " (permitido " + MIN_BODY_BYTES + ".." + MAX_BODY_BYTES + ")");
        }
    }

    static byte[] readExactly(InputStream in, int n, String part) throws IOException {
        byte[] buffer = new byte[n];
        int offset = 0;
        while (offset < n) {
            int read = in.read(buffer, offset, n - offset);
            if (read < 0) {
                throw new EOFException("Conexión cerrada durante la lectura de la " + part
                        + " (" + offset + "/" + n + " bytes)");
            }
            offset += read;
        }
        return buffer;
    }

    // ---------------------------------------------------------------- escritura

    /** Construye cabecera + cuerpo en un único arreglo. */
    public static byte[] encode(byte[] body) throws FrameException {
        validateLength(body.length);
        byte[] frame = new byte[HEADER_BYTES + body.length];
        int n = body.length;
        frame[0] = (byte) (n >>> 24);
        frame[1] = (byte) (n >>> 16);
        frame[2] = (byte) (n >>> 8);
        frame[3] = (byte) n;
        System.arraycopy(body, 0, frame, HEADER_BYTES, n);
        return frame;
    }

    /**
     * Escribe una trama completa con una sola llamada a {@code write} y hace flush.
     * El llamador es responsable de que dos hilos no escriban a la vez en el mismo
     * stream (ver {@link TcpClient} y {@link ConnectionHandler}).
     */
    public static void writeFrame(OutputStream out, byte[] body) throws IOException {
        out.write(encode(body));
        out.flush();
    }

    public static void writeMessage(OutputStream out, String message) throws IOException {
        writeFrame(out, encodeUtf8(message));
    }

    // -------------------------------------------------------------------- UTF-8

    /** Decodificación estricta: secuencias inválidas producen {@link FrameException}, no '�'. */
    public static String decodeUtf8(byte[] body) throws FrameException {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(body))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new FrameException("Cuerpo con UTF-8 inválido");
        }
    }

    /**
     * Codificación estricta: un String con surrogates sueltos no es texto Unicode
     * válido. {@code String.getBytes} lo reemplazaría en silencio por '?'.
     */
    public static byte[] encodeUtf8(String text) throws FrameException {
        try {
            ByteBuffer buffer = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(text));
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return bytes;
        } catch (CharacterCodingException e) {
            throw new FrameException("Texto no representable en UTF-8 (surrogate suelto)");
        }
    }
}
