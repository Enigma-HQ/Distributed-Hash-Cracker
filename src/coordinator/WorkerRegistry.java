package coordinator;

import common.Protocol;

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
}
