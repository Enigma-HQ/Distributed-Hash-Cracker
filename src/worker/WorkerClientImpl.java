package worker;

import common.Protocol;
import contracts.SearchEngine;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Person 2 — Worker Networking.
 *
 * Connects to the coordinator, registers, then loops forever reading
 * messages off the socket: JOB sets what we're searching for, CHUNK hands
 * us a range to search (handed off to SearchEngine), ABORT cancels an
 * in-progress search.
 *
 * Key design point: reading CHUNK and running search() can't happen on the
 * same thread. search() can take seconds, and ABORT has to be able to
 * interrupt it "within roughly a second" (per spec) — which only works if
 * this worker is still blocked on readLine() listening for ABORT while the
 * search runs. So the read loop stays on the calling thread and hands each
 * chunk off to a single background thread to actually run the engine.
 */
public class WorkerClientImpl implements WorkerClient {

    private static final long HEARTBEAT_INTERVAL_MS = 1_000L;

    private final SearchEngine engine;
    private final int cores;

    private Socket socket;
    private BufferedReader in;
    private PrintWriter out;
    private String workerId;
    private HeartbeatSender heartbeatSender;

    // Set once a JOB message arrives; search() can't start without these.
    private volatile String targetHash;
    private volatile String charset;
    private volatile int length;

    // Shared with whatever search() call is currently running, so ABORT
    // (read on this class's main loop thread) can stop it (running on
    // searchExecutor's thread).
    private volatile AtomicBoolean abortFlag = new AtomicBoolean(false);

    // Runs engine.search() off the read-loop thread, one chunk at a time.
    private final ExecutorService searchExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "worker-search");
        t.setDaemon(true);
        return t;
    });

    private volatile boolean running = false;

    public WorkerClientImpl(SearchEngine engine, int cores) {
        this.engine = engine;
        this.cores = cores;
    }

    @Override
    public void connect(String coordinatorIp, int port, String workerId, int cores) throws IOException {
        this.workerId = workerId;
        this.socket = new Socket(coordinatorIp, port);
        this.in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        this.out = new PrintWriter(socket.getOutputStream(), true /* autoFlush */, StandardCharsets.UTF_8);

        // REGISTER <workerId> <coreCount> — identical whether the search
        // just started or is already underway server-side, so this same
        // connect() path covers both a fresh start and joining mid-run.
        out.println(Protocol.register(workerId, cores));

        // Start heartbeats only after REGISTER so the coordinator has our ID.
        heartbeatSender = new HeartbeatSender(out, workerId, HEARTBEAT_INTERVAL_MS);
        heartbeatSender.start();
    }

    @Override
    public void run() {
        running = true;
        try {
            String line;
            while (running && (line = in.readLine()) != null) {
                try {
                    handleLine(line);
                } catch (RuntimeException e) {
                    // A malformed/unexpected line must not kill the read loop.
                    System.err.println("[" + workerId + "] bad message '"
                            + line + "': " + e);
                }
            }
        } catch (IOException e) {
            // Coordinator closed the connection, network dropped, etc.
            // Nothing to recover here on the worker side: stop cleanly.
            System.err.println("[" + workerId + "] connection lost: " + e.getMessage());
        } finally {
            shutdown();
        }
    }

    private void handleLine(String line) {
        if (line.isBlank()) {
            return;
        }
        String[] tokens = Protocol.tokenize(line);
        String type = tokens[0];

        switch (type) {
            case Protocol.REGISTERED -> {
                System.out.println("[" + workerId + "] registered with coordinator");
            }
            case Protocol.JOB -> {
                // JOB <targetHash> <charset> <length>
                this.targetHash = tokens[1];
                this.charset = tokens[2];
                this.length = Integer.parseInt(tokens[3]);
                System.out.println("[" + workerId + "] job received: length="
                        + length + ", charset size=" + charset.length());
            }
            case Protocol.CHUNK -> {
                // CHUNK <start> <end>
                long start = Long.parseLong(tokens[1]);
                long end = Long.parseLong(tokens[2]);
                dispatchChunk(start, end);
            }
            case Protocol.ABORT -> {
                // Flip the flag so any in-progress search returns promptly,
                // then leave the read loop so the process can exit cleanly.
                abortFlag.set(true);
                running = false;
                System.out.println("[" + workerId + "] abort received — stopping");
            }
            default -> {
                if (type.startsWith("REJECTED")) {
                    System.err.println("[" + workerId + "] coordinator rejected: " + line);
                } else {
                    // Forward-compatible: ignore unknown types rather than
                    // crash the loop.
                    System.err.println("[" + workerId + "] ignoring unknown message: " + line);
                }
            }
        }
    }

    private void dispatchChunk(long start, long end) {
        if (targetHash == null) {
            System.err.println("[" + workerId + "] got CHUNK before JOB — ignoring");
            return;
        }

        // Fresh flag per chunk: an ABORT from a previous (already-finished)
        // chunk must not poison the next one.
        AtomicBoolean myAbortFlag = new AtomicBoolean(false);
        this.abortFlag = myAbortFlag;

        searchExecutor.submit(() -> {
            Optional<String> result = engine.search(
                    start, end, cores, targetHash, charset, length, myAbortFlag);

            if (myAbortFlag.get()) {
                // Aborted mid-chunk (a match was found elsewhere, or the job
                // was cancelled). The spec doesn't have the worker report
                // anything in this case — the coordinator already knows it
                // sent ABORT — so just stop quietly.
                return;
            }

            if (result.isPresent()) {
                out.println(Protocol.found(workerId, result.get()));
            } else {
                out.println(Protocol.done(workerId, start, end));
            }
        });
    }

    private void shutdown() {
        running = false;
        if (heartbeatSender != null) {
            heartbeatSender.stop();
        }
        searchExecutor.shutdownNow();
        try {
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        } catch (IOException ignored) {
            // best-effort close
        }
    }
}
