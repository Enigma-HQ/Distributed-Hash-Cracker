package coordinator;

import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Consumer;

public interface HeartbeatMonitor {
    /** Call on REGISTER and on every HEARTBEAT. */
    void recordHeartbeat(String workerId);

    /** Starts the background timeout check. Call once. */
    void start(long timeoutMs, Consumer<String> onWorkerTimeout);

    /** Stops tracking a worker that disconnected and was already handled. */
    void remove(String workerId);

    /** Stops the background check. */
    void stop();

    class Impl implements HeartbeatMonitor {
        // workerId -> System.nanoTime() of the last heartbeat
        private final ConcurrentHashMap<String, Long> lastSeen = new ConcurrentHashMap<>();
        private final ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        @Override
        public void recordHeartbeat(String workerId) {
            lastSeen.put(workerId, System.nanoTime());
        }

        @Override
        public void start(long timeoutMs, Consumer<String> onWorkerTimeout) {
            long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            long periodMs = Math.max(1, timeoutMs / 4);
            scheduler.scheduleAtFixedRate(
                    () -> check(timeoutNanos, onWorkerTimeout),
                    periodMs, periodMs, TimeUnit.MILLISECONDS);
        }

        private void check(long timeoutNanos, Consumer<String> onWorkerTimeout) {
            for (Map.Entry<String, Long> entry : lastSeen.entrySet()) {
                String id = entry.getKey();
                Long seen = entry.getValue();
                if (System.nanoTime() - seen <= timeoutNanos) continue;

                // Removes only if no new heartbeat arrived meanwhile,
                // so each death is reported once.
                if (lastSeen.remove(id, seen)) {
                    try {
                        onWorkerTimeout.accept(id);
                    } catch (RuntimeException e) {
                        // An uncaught exception would silently cancel all future checks.
                        System.err.println("Timeout callback failed for " + id + ": " + e);
                    }
                }
            }
        }

        @Override
        public void remove(String workerId) {
            lastSeen.remove(workerId);
        }

        @Override
        public void stop() {
            scheduler.shutdownNow();
        }
    }
}