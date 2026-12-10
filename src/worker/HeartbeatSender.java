package worker;

import java.io.PrintWriter;
import java.util.concurrent.*;

public class HeartbeatSender {
    private final PrintWriter out;
    private final String workerId;
    private final long intervalMs;
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    public HeartbeatSender(PrintWriter out, String workerId, long intervalMs) {
        this.out = out;
        this.workerId = workerId;
        this.intervalMs = intervalMs;
    }

    /** Call once, after REGISTER has been sent. */
    public void start() {
        scheduler.scheduleAtFixedRate(this::send, 0, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void send() {
        out.println("HEARTBEAT " + workerId); // one call, so lines don't mix
        // PrintWriter never throws; checkError() flushes and reports failure.
        if (out.checkError()) {
            scheduler.shutdown();
        }
    }

    public void stop() {
        scheduler.shutdownNow();
    }
}