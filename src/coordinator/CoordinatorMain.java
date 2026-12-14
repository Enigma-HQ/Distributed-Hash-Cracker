package coordinator;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Entry point for the coordinator.
 *
 * Usage:
 *   java coordinator.CoordinatorMain <port> <targetHash> <charset> <length> [initialChunkSize]
 */
public class CoordinatorMain {

    private static final long DEFAULT_INITIAL_CHUNK_SIZE = 100_000L;
    private static final long HEARTBEAT_TIMEOUT_MS = 5_000L;

    // After the search finishes, stay up to serve the final dashboard snapshot
    // until no /api/status poll has arrived for this long.
    private static final long STATUS_IDLE_TIMEOUT_MS =
            Long.getLong("status.idle.timeout.ms", 30_000L);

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
        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicLong lastStatusNanos = new AtomicLong(System.nanoTime());

        Runnable onStatus = () -> lastStatusNanos.set(System.nanoTime());

        try (ServerSocket serverSocket = new ServerSocket(port)) {

            // Called once when a match is found or the keyspace is exhausted:
            // tell every worker to stop, then keep accepting STATUS requests
            // until the dashboard goes quiet so the result can be displayed.
            Runnable onFinished = () -> {
                if (finished.compareAndSet(false, true)) {
                    registry.broadcastAbort();
                    lastStatusNanos.set(System.nanoTime());
                    System.out.println("Search finished. Dashboard stays live for "
                            + (STATUS_IDLE_TIMEOUT_MS / 1000) + "s after the last status poll.");

                    Thread watchdog = new Thread(() -> {
                        while (true) {
                            long idleMs = (System.nanoTime() - lastStatusNanos.get())
                                    / 1_000_000L;
                            if (idleMs >= STATUS_IDLE_TIMEOUT_MS) {
                                break;
                            }
                            try {
                                Thread.sleep(250L);
                            } catch (InterruptedException e) {
                                return;
                            }
                        }
                        shuttingDown.set(true);
                        try {
                            serverSocket.close();
                        } catch (IOException ignored) {
                            // best-effort close to unblock accept()
                        }
                    }, "finish-watchdog");
                    watchdog.setDaemon(true);
                    watchdog.start();
                }
            };

            System.out.println("Coordinator listening on port " + port);
            System.out.println("Target hash: " + targetHash);
            System.out.println("Charset size: " + charset.length()
                    + ", password length: " + length);
            System.out.println("Keyspace candidates: " + session.getTotalCandidates());

            while (true) {
                Socket workerSocket = serverSocket.accept();
                pool.execute(new ClientHandler(
                        workerSocket, registry, session, heartbeatMonitor,
                        onFinished, onStatus));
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
