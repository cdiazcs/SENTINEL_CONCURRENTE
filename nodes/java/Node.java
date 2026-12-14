import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

public class Node {
    static final int MAX_FRAME = 65536;
    static void handle(Socket socket) {
        try (Socket s = socket;
             DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            s.setSoTimeout(10000);
            while (true) {
                int n = in.readInt();
                if (n < 1 || n > MAX_FRAME) return;
                byte[] data = new byte[n];
                in.readFully(data);
                String msg = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
                String reply = msg.equals("PING") ? "PONG" : msg.startsWith("ECHO ") ? msg : "ERROR UNKNOWN_COMMAND";
                byte[] raw = reply.getBytes(StandardCharsets.UTF_8);
                out.writeInt(raw.length);
                out.write(raw);
                out.flush();
            }
        } catch (IOException ignored) { }
    }
    public static void main(String[] args) throws IOException {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9102;
        ExecutorService pool = Executors.newFixedThreadPool(32);
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress(host, port));
            System.out.println("Java TCP " + host + ":" + port);
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handle(client));
            }
        } finally { pool.shutdownNow(); }
    }
}
