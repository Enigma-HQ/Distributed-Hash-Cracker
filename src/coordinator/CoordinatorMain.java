package coordinator;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Entry point for the coordinator.
 *
 * Usage:
 *   java coordinator.CoordinatorMain <port> <targetHash> <charset> <length> [initialChunkSize]
 */
public class CoordinatorMain {

    private static final long DEFAULT_INITIAL_CHUNK_SIZE = 100_000L;

    public static void main(String[] args) {

        if (args.length < 4 || args.length > 5) {
            System.err.println("Usage: java coordinator.CoordinatorMain "
                    + "<port> <targetHash> <charset> <length> [initialChunkSize]");
            System.exit(1);
            return;
        }

        int port = Integer.parseInt(args[0]);
        String targetHash = args[1];
        String charset = args[2];
        int length = Integer.parseInt(args[3]);
        long initialChunkSize = args.length == 5
                ? Long.parseLong(args[4])
                : DEFAULT_INITIAL_CHUNK_SIZE;

        WorkerRegistry registry = new WorkerRegistry();
        SearchSession session = new SearchSession(
                targetHash, charset, length, initialChunkSize);

        ExecutorService pool = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(port)) {

            System.out.println("Coordinator listening on port " + port);
            System.out.println("Target hash: " + targetHash);
            System.out.println("Charset size: " + charset.length()
                    + ", password length: " + length);
            System.out.println("Keyspace candidates: " + session.getTotalCandidates());

            while (true) {
                Socket workerSocket = serverSocket.accept();
                System.out.println("Worker connected: "
                        + workerSocket.getRemoteSocketAddress());
                pool.execute(new ClientHandler(workerSocket, registry, session));
            }

        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            pool.shutdown();
        }
    }
}
