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

    private final Object writeLock = new Object();
    private BufferedReader reader;
    private PrintWriter writer;
    private IOException initError;
    private String workerId;

    public ClientHandler(Socket socket, WorkerRegistry registry,
                         SearchSession session) {
        this.socket = socket;
        this.registry = registry;
        this.session = session;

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
            registry.broadcast(Protocol.ABORT);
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
            registry.broadcastAbort();
        } else {
            send(Protocol.ABORT);
        }
    }

    private void handleHeartbeat(String[] parts) {
        // Liveness tracking is WIP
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
