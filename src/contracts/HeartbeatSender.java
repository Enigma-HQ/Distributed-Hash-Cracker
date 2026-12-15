package contracts;

import java.io.PrintWriter;

public interface HeartbeatSender {
    /**
     * Starts sending HEARTBEAT <workerId> over out every intervalMs, on its own
     * thread.
     */
    void start(PrintWriter out, String workerId, long intervalMs);
}