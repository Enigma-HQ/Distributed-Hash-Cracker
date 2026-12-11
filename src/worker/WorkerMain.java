package worker;

import engine.SearchEngineImpl;

/**
 * Entry point for a worker process.
 *
 * Usage:
 *   java worker.WorkerMain <coordinatorIp> <port> <workerId> <cores>
 *
 * Swap StubSearchEngine for Person 1's real engine.SearchEngineImpl once
 * it's ready — nothing else in this file changes.
 */
public class WorkerMain {
    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println("Usage: java worker.WorkerMain <coordinatorIp> <port> <workerId> <cores>");
            System.exit(1);
        }

        String coordinatorIp = args[0];
        int port = Integer.parseInt(args[1]);
        String workerId = args[2];
        int cores = Integer.parseInt(args[3]);

        contracts.SearchEngine engine = new SearchEngineImpl();
        WorkerClient client = new WorkerClientImpl(engine, cores);

        client.connect(coordinatorIp, port, workerId, cores);
        System.out.println("[" + workerId + "] connected to " + coordinatorIp + ":" + port);
        client.run();
        System.out.println("[" + workerId + "] shut down");
    }
}
