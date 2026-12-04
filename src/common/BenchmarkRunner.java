package common;

import contracts.SearchEngine;
import engine.SearchEngineImpl;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;


public class BenchmarkRunner {

    private static final String CHARSET = "abcdefghijklmnopqrstuvwxyz";
    private static final int LENGTH = 5; // 26^5 = 11,881,376 -- big enough to take real time
    private static final long RANGE_SIZE = 5_000_000; // how many candidates each benchmark run scans


    private static final String UNMATCHABLE_HASH =
            "0000000000000000000000000000000000000000000000000000000000000000";

    private static final int RUNS_PER_CONFIG = 3; // repeat a few times to smooth out noise

    public static void main(String[] args) {
        SearchEngine engine = new SearchEngineImpl();
        int availableCores = Runtime.getRuntime().availableProcessors();

        System.out.println("=== Single-Machine Benchmark ===");
        System.out.println("Charset size: " + CHARSET.length() + ", password length: " + LENGTH);
        System.out.println("Range size: " + RANGE_SIZE + " candidates (exhaustion case -- no match)");
        System.out.println("Available cores on this machine: " + availableCores);
        System.out.println();


        System.out.println("Warming up JIT...");
        engine.search(0, RANGE_SIZE, 1, UNMATCHABLE_HASH, CHARSET, LENGTH, new AtomicBoolean(false));
        System.out.println();

        // --- 1 thread ---
        long singleThreadMs = benchmarkConfig(engine, 1, "1 thread");

        // --- all available cores ---
        long multiThreadMs = benchmarkConfig(engine, availableCores, availableCores + " threads (all cores)");

        // --- summary ---
        System.out.println("=== Results ===");
        System.out.println("1 thread:              " + singleThreadMs + " ms (average)");
        System.out.println(availableCores + " threads (all cores): " + multiThreadMs + " ms (average)");

        if (multiThreadMs > 0) {
            double speedup = (double) singleThreadMs / (double) multiThreadMs;
            System.out.printf("Speedup: %.2fx%n", speedup);
        }

        if (availableCores <= 1) {
            System.out.println();
            System.out.println("NOTE: This machine only reports " + availableCores + " core(s) available.");
            System.out.println("Multi-threading cannot show real speedup here -- it may even be");
            System.out.println("slightly SLOWER than 1 thread due to thread pool overhead with no");
            System.out.println("actual parallelism to exploit. Run this on a multi-core machine to");
            System.out.println("see the real speedup this benchmark is designed to demonstrate.");
        }
    }

    /**
     * Runs the same search RUNS_PER_CONFIG times with the given thread
     * count, prints each individual run's time, and returns the average
     * in milliseconds.
     */
    private static long benchmarkConfig(SearchEngine engine, int numThreads, String label) {
        System.out.println("Running: " + label);
        long totalNanos = 0;

        for (int run = 1; run <= RUNS_PER_CONFIG; run++) {
            long startNanos = System.nanoTime();

            Optional<String> result = engine.search(
                    0, RANGE_SIZE, numThreads, UNMATCHABLE_HASH, CHARSET, LENGTH, new AtomicBoolean(false));

            long elapsedNanos = System.nanoTime() - startNanos;
            totalNanos += elapsedNanos;

            long elapsedMs = elapsedNanos / 1_000_000;
            System.out.println("  Run " + run + ": " + elapsedMs + " ms"
                    + (result.isPresent() ? " (WARNING: unexpected match found!)" : ""));
        }

        long avgMs = (totalNanos / RUNS_PER_CONFIG) / 1_000_000;
        System.out.println("  Average: " + avgMs + " ms");
        System.out.println();
        return avgMs;
    }
}