package coordinator;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Entry point for the coordinator.
 *
 * Usage:
 *   java coordinator.CoordinatorMain <port> <targetHash> <charset> <length> [initialChunkSize]
 */
public class CoordinatorMain {

    private static final long DEFAULT_INITIAL_CHUNK_SIZE = 100_000L;
    private static final long HEARTBEAT_TIMEOUT_MS = 5_000L;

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
        HeartbeatMonitor heartbeatMonitor = new HeartbeatMonitor.Impl();

        heartbeatMonitor.start(HEARTBEAT_TIMEOUT_MS, workerId -> {
            ClientHandler handler = registry.remove(workerId);
            if (handler != null) {
                System.out.println("Worker timed out: " + workerId);
                handler.close();
            }
            session.requeueWorker(workerId);
        });

        ExecutorService pool = Executors.newCachedThreadPool();
        AtomicBoolean shuttingDown = new AtomicBoolean(false);

        try (ServerSocket serverSocket = new ServerSocket(port)) {

            // Called once when a match is found or the keyspace is exhausted:
            // tell every worker to stop, then break the accept loop so the
            // process can exit on its own.
            Runnable onFinished = () -> {
                if (shuttingDown.compareAndSet(false, true)) {
                    registry.broadcastAbort();
                    try {
                        serverSocket.close();
                    } catch (IOException ignored) {
                        // best-effort close to unblock accept()
                    }
                }
            };

            System.out.println("Coordinator listening on port " + port);
            System.out.println("Target hash: " + targetHash);
            System.out.println("Charset size: " + charset.length()
                    + ", password length: " + length);
            System.out.println("Keyspace candidates: " + session.getTotalCandidates());

            while (true) {
                Socket workerSocket = serverSocket.accept();
                System.out.println("Worker connected: "
                        + workerSocket.getRemoteSocketAddress());
                pool.execute(new ClientHandler(
                        workerSocket, registry, session, heartbeatMonitor,
                        onFinished));
            }

        } catch (IOException e) {
            // Closing the ServerSocket to end the loop raises an
            // IOException; that is expected during normal shutdown.
            if (!shuttingDown.get()) {
                e.printStackTrace();
            }
        } finally {
            heartbeatMonitor.stop();
            pool.shutdownNow();
        }
    }
}
