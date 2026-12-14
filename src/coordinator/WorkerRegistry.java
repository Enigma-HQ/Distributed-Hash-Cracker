package coordinator;

import common.Protocol;

import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

public class WorkerRegistry {

    private final ConcurrentHashMap<String, ClientHandler> workers =
            new ConcurrentHashMap<>();

    public boolean register(String workerId, ClientHandler handler) {
        return workers.putIfAbsent(workerId, handler) == null;
    }

    public boolean remove(String workerId, ClientHandler handler) {
        return workers.remove(workerId, handler);
    }

    /** Removes and returns the handler for this worker, or null if absent. */
    public ClientHandler remove(String workerId) {
        return workers.remove(workerId);
    }

    public void sendTo(String workerId, String message) {
        ClientHandler handler = workers.get(workerId);
        if (handler != null) {
            handler.send(message);
        }
    }

    public void broadcast(String message) {
        for (ClientHandler handler : workers.values()) {
            handler.send(message);
        }
    }

    public void broadcastAbort() {
        broadcast(Protocol.ABORT);
    }

    public int size() {
        return workers.size();
    }

    public Collection<ClientHandler> values() {
        return workers.values();
    }
}
