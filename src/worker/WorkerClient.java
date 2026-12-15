package worker;

import java.io.IOException;

/**
 * Person 2's interface to deliver, exactly as specified in the delivery plan.
 */
public interface WorkerClient {
    /** Connects to the coordinator and sends the REGISTER message. */
    void connect(String coordinatorIp, int port, String workerId, int cores) throws IOException;

    /**
     * Runs the main read loop: receive CHUNK, search, report DONE/FOUND, until
     * ABORT or disconnect.
     */
    void run();
}
