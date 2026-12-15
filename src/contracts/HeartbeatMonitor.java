package contracts;

import java.util.function.Consumer;

public interface HeartbeatMonitor {
    /** Records that a heartbeat was just received from this worker. */
    void recordHeartbeat(String workerId);

    /**
     * Starts a background check: any worker silent longer than timeoutMs triggers
     * onWorkerTimeout.
     */
    void start(long timeoutMs, Consumer<String> onWorkerTimeout);
}