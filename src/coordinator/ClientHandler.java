package coordinator;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import common.ChunkRange;
import common.Protocol;
import common.ProtocolParser;

// Handles one connected worker

public class ClientHandler implements Runnable {

    private final Socket socket;
    private final WorkerRegistry registry;
    private final SearchSession session;
    private final HeartbeatMonitor heartbeatMonitor;
    private final Runnable onFinished;
    private final Runnable onStatus;

    private final Object writeLock = new Object();
    private BufferedReader reader;
    private PrintWriter writer;
    private IOException initError;
    private String workerId;

    // Telemetry for the live dashboard.
    private volatile int cores;
    private volatile String deviceIp;
    private volatile long lastHeartbeatNanos;

    public ClientHandler(Socket socket, WorkerRegistry registry,
            SearchSession session, HeartbeatMonitor heartbeatMonitor,
            Runnable onFinished, Runnable onStatus) {
        this.socket = socket;
        this.registry = registry;
        this.session = session;
        this.heartbeatMonitor = heartbeatMonitor;
        this.onFinished = onFinished;
        this.onStatus = onStatus;

        this.deviceIp = socket.getInetAddress() != null
                ? socket.getInetAddress().getHostAddress()
                : "unknown";

        try {
            reader = new BufferedReader(new InputStreamReader(
                    socket.getInputStream(), StandardCharsets.UTF_8));
            writer = new PrintWriter(new OutputStreamWriter(
                    socket.getOutputStream(), StandardCharsets.UTF_8), true);
        } catch (IOException e) {
            initError = e;
        }
    }

    @Override
    public void run() {
        try {
            if (initError != null) {
                throw initError;
            }

            String message;
            while ((message = reader.readLine()) != null) {
                try {
                    String[] parts = ProtocolParser.parse(message);
                    switch (parts[0]) {
                        case Protocol.REGISTER -> handleRegister(parts);
                        case Protocol.DONE -> handleDone(parts);
                        case Protocol.FOUND -> handleFound(parts);
                        case Protocol.HEARTBEAT -> handleHeartbeat(parts);
                        case Protocol.INFO -> handleInfo(parts);
                        case Protocol.STATUS -> handleStatus(parts);
                        default ->
                            System.out.println("Unknown message: " + parts[0]);
                    }
                } catch (IllegalArgumentException e) {
                    System.out.println("INVALID MESSAGE: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            System.out.println("Worker connection error: " + e.getMessage());
        } finally {
            if (workerId != null) {
                registry.remove(workerId, this);
                heartbeatMonitor.remove(workerId);
                session.requeueWorker(workerId);
                System.out.println("Worker disconnected: " + workerId);
            }
            try {
                socket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    public void send(String message) {
        synchronized (writeLock) {
            if (writer != null) {
                writer.println(message);
            }
        }
    }

    // Message handling

    private void handleRegister(String[] parts) {
        if (workerId != null) {
            send("REJECTED Already registered");
            return;
        }

        String id = parts[1];
        int cores = Integer.parseInt(parts[2]);

        if (!registry.register(id, this)) {
            send("REJECTED Worker ID already connected");
            return;
        }

        workerId = id;
        this.cores = cores;
        lastHeartbeatNanos = System.nanoTime();
        heartbeatMonitor.recordHeartbeat(id);
        System.out.println("Worker registered: " + id + " (" + cores + " cores)");

        send(Protocol.REGISTERED);
        send(Protocol.job(session.getTargetHash(), session.getCharset(),
                session.getLength()));
        assignNext();
    }

    private void handleDone(String[] parts) {
        if (workerId == null) {
            send("REJECTED Not registered");
            return;
        }

        String id = parts[1];
        long start = Long.parseLong(parts[2]);
        long end = Long.parseLong(parts[3]);

        if (!workerId.equals(id)) {
            send("REJECTED Wrong worker id");
            return;
        }

        if (!session.complete(workerId, start, end)) {
            send("REJECTED Invalid chunk assignment");
            return;
        }

        System.out.println(workerId + " completed [" + start + ", " + end + ")");

        if (session.isComplete()) {
            System.out.println("SEARCH COMPLETED! Keyspace exhausted, no match.");
            onFinished.run();
            return;
        }

        assignNext();
    }

    private void handleFound(String[] parts) {
        if (workerId == null) {
            send("REJECTED Not registered");
            return;
        }

        String id = parts[1];
        String password = parts[2];

        if (!workerId.equals(id)) {
            send("REJECTED Wrong worker id");
            return;
        }

        if (session.tryFound(password)) {
            System.out.println("Password found by " + workerId + ": " + password);
            onFinished.run();
        } else {
            send(Protocol.ABORT);
        }
    }

    private void handleHeartbeat(String[] parts) {
        if (workerId != null) {
            lastHeartbeatNanos = System.nanoTime();
            heartbeatMonitor.recordHeartbeat(workerId);
        }
    }

    // INFO <workerId> <ip>
    private void handleInfo(String[] parts) {
        if (workerId != null && workerId.equals(parts[1])) {
            deviceIp = parts[2];
        }
    }

    // STATUS replies with a single-line JSON snapshot of the whole session.
    private void handleStatus(String[] parts) {
        onStatus.run();
        send(buildStatusJson());
    }

    private String buildStatusJson() {
        long now = System.nanoTime();
        StringBuilder sb = new StringBuilder(256);

        sb.append("{\"total\":").append(session.getTotalCandidates())
                .append(",\"completed\":").append(session.getCompletedCandidates())
                .append(",\"found\":");

        String found = session.getFoundPassword();
        if (found == null) {
            sb.append("null");
        } else {
            appendString(sb, found);
        }

        sb.append(",\"elapsedMs\":").append(session.getElapsedMillis())
                .append(",\"running\":").append(session.isRunning())
                .append(",\"devices\":[");
        boolean first = true;
        for (ClientHandler handler : registry.values()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            handler.appendDeviceJson(sb, now);
        }
        sb.append("]}");
        return sb.toString();
    }

    private void appendDeviceJson(StringBuilder sb, long now) {
        ChunkRange range = session.getAssignment(workerId);
        double rate = session.getWorkerThroughput(workerId);
        long ageMs = Math.max(0L, (now - lastHeartbeatNanos) / 1_000_000L);

        sb.append("{\"id\":");
        appendString(sb, workerId);
        sb.append(",\"ip\":");
        appendString(sb, deviceIp);
        sb.append(",\"cores\":").append(cores);
        sb.append(",\"lastHeartbeatMs\":").append(ageMs);
        sb.append(",\"throughput\":").append(Math.round(rate * 10.0) / 10.0);
        sb.append(",\"start\":").append(range == null ? -1 : range.start);
        sb.append(",\"end\":").append(range == null ? -1 : range.end);
        sb.append('}');
    }

    private static void appendString(StringBuilder sb, String value) {
        sb.append('"');
        if (value != null) {
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                switch (c) {
                    case '"' -> sb.append("\\\"");
                    case '\\' -> sb.append("\\\\");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            sb.append(String.format("\\u%04x", (int) c));
                        } else {
                            sb.append(c);
                        }
                    }
                }
            }
        }
        sb.append('"');
    }

    // closes the connection ,used when the monitor declares this worker dead.
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private void assignNext() {
        if (session.isFinished()) {
            send(Protocol.ABORT);
            return;
        }

        ChunkRange range = session.assign(workerId);

        if (range == null) {
            // WIP
            return;
        }

        send(Protocol.chunk(range.start, range.end));
    }
}
