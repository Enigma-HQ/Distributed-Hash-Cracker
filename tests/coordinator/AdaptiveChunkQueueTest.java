package coordinator;

import common.ChunkRange;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class AdaptiveChunkQueueTest {

    public static void main(String[] args) throws Exception {
        testFixedSizePartitioning();
        testRetryAndIdempotence();
        testNoAvailableWorkIsNotCompletion();
        testOneAssignmentPerWorker();
        testWorkerAwareCompletion();
        testFastWorkerGetsLargerChunk();
        testSlowWorkerGetsSmallerChunk();
        testSmoothing();
        testWorkerEstimatesAreIndependent();
        testKeyspaceAndValidation();
        testLongBoundary();
        testConcurrentScheduling();

        System.out.println("All 12 scheduler tests passed.");
    }

    private static void testFixedSizePartitioning() {
        AdaptiveChunkQueue queue = fixedQueue(10, 4);

        equalRange(queue.nextChunk("a"), 0, 4);
        equalRange(queue.nextChunk("b"), 4, 8);
        equalRange(queue.nextChunk("c"), 8, 10);

        check(queue.nextChunk("d") == null,
                "No fresh work should remain");

        queue.markComplete(0, 4);
        queue.markComplete(4, 8);
        queue.markComplete(8, 10);

        check(queue.isComplete(), "Keyspace should be complete");
        equal(10, queue.getCompletedCandidates(), "Completed");
        equal(0, queue.getInFlightCandidates(), "In flight");
        equal(0, queue.getUnassignedCandidates(), "Unassigned");
    }

    private static void testRetryAndIdempotence() {
        AdaptiveChunkQueue queue = fixedQueue(10, 4);

        queue.nextChunk("dead-worker");
        queue.requeue(0, 4);
        queue.requeue(0, 4);

        equal(1, queue.getRetryChunkCount(),
                "Duplicate requeue must not duplicate work");

        equalRange(queue.nextChunk("replacement"), 0, 4);

        check(!queue.markComplete("dead-worker", 0, 4),
                "Old owner must not complete reassigned work");

        check(!queue.requeue("dead-worker", 0, 4),
                "Old owner must not requeue reassigned work");

        check(queue.markComplete("replacement", 0, 4),
                "Current owner should complete work");

        queue.markComplete(0, 4);
        queue.requeue(0, 4);

        equal(4, queue.getCompletedCandidates(),
                "Duplicate completion must not double count");
        equal(0, queue.getRetryChunkCount(),
                "Completed work must not be requeued");

        equalRange(queue.nextChunk("replacement"), 4, 8);

        check(queue.requeueWorker("replacement"),
                "Worker assignment should be recovered");
        check(!queue.requeueWorker("replacement"),
                "Repeated worker recovery should do nothing");

        equalRange(queue.nextChunk("another-worker"), 4, 8);
    }

    private static void testNoAvailableWorkIsNotCompletion() {
        AdaptiveChunkQueue queue = fixedQueue(5, 5);

        queue.nextChunk("a");

        check(queue.nextChunk("b") == null,
                "Everything is currently assigned");
        check(!queue.isComplete(),
                "In-flight work is not completed work");

        queue.markComplete(0, 5);

        check(queue.isComplete(), "Completion should now be true");
    }

    private static void testOneAssignmentPerWorker() {
        AdaptiveChunkQueue queue = fixedQueue(20, 5);

        queue.nextChunk("a");

        expect(IllegalStateException.class,
                () -> queue.nextChunk("a"));

        equalRange(queue.getAssignment("a"), 0, 5);
        equal(5, queue.getInFlightCandidates(), "In flight");
        equal(15, queue.getUnassignedCandidates(), "Unassigned");
    }

    private static void testWorkerAwareCompletion() {
        AdaptiveChunkQueue queue = fixedQueue(10, 5);

        queue.nextChunk("owner");

        check(!queue.markComplete("stranger", 0, 5),
                "Wrong worker must be rejected");
        equal(0, queue.getCompletedCandidates(), "Completed");

        check(queue.markComplete("owner", 0, 5),
                "Owner should be accepted");
        check(queue.getAssignment("owner") == null,
                "Finished assignment should be cleared");
    }

    private static void testFastWorkerGetsLargerChunk() {
        AtomicLong clock = new AtomicLong();

        AdaptiveChunkQueue queue = new AdaptiveChunkQueue(
                10_000, 100, 10, 1_000,
                1_000, 1.0, clock::get);

        queue.nextChunk("fast");
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
        queue.markComplete("fast", 0, 100);

        equal(1_000, queue.getRecommendedChunkSize("fast"),
                "Fast worker chunk size");

        equalRange(queue.nextChunk("fast"), 100, 1_100);
    }

    private static void testSlowWorkerGetsSmallerChunk() {
        AtomicLong clock = new AtomicLong();

        AdaptiveChunkQueue queue = new AdaptiveChunkQueue(
                10_000, 100, 10, 1_000,
                1_000, 1.0, clock::get);

        queue.nextChunk("slow");
        clock.addAndGet(TimeUnit.SECONDS.toNanos(10));
        queue.markComplete("slow", 0, 100);

        equal(10, queue.getRecommendedChunkSize("slow"),
                "Slow worker chunk size");

        equalRange(queue.nextChunk("slow"), 100, 110);
    }

    private static void testSmoothing() {
        AtomicLong clock = new AtomicLong();

        AdaptiveChunkQueue queue = new AdaptiveChunkQueue(
                10_000, 100, 1, 1_000,
                1_000, 0.5, clock::get);

        queue.nextChunk("a");
        clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
        queue.markComplete("a", 0, 100);

        equal(100, queue.getRecommendedChunkSize("a"),
                "First throughput estimate");

        queue.nextChunk("a");
        clock.addAndGet(TimeUnit.SECONDS.toNanos(2));
        queue.markComplete("a", 100, 200);

        
        equal(75, queue.getRecommendedChunkSize("a"),
                "Smoothed throughput estimate");
    }

    private static void testWorkerEstimatesAreIndependent() {
        AtomicLong clock = new AtomicLong();

        AdaptiveChunkQueue queue = new AdaptiveChunkQueue(
                10_000, 100, 10, 1_000,
                1_000, 1.0, clock::get);

        queue.nextChunk("fast");
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
        queue.markComplete("fast", 0, 100);

        equal(1_000, queue.getRecommendedChunkSize("fast"),
                "Known fast worker");
        equal(100, queue.getRecommendedChunkSize("new-worker"),
                "New worker should retain initial size");
    }

    private static void testKeyspaceAndValidation() {
        equal(2_176_782_336L,
                AdaptiveChunkQueue.calculateKeyspaceSize(36, 6),
                "36^6");
        equal(1,
                AdaptiveChunkQueue.calculateKeyspaceSize(36, 0),
                "Zero-length password");
        equal(1,
                AdaptiveChunkQueue.calculateKeyspaceSize(1, 100),
                "Single-character alphabet");

        expect(IllegalArgumentException.class,
                () -> AdaptiveChunkQueue.calculateKeyspaceSize(36, 13));
        expect(IllegalArgumentException.class,
                () -> AdaptiveChunkQueue.calculateKeyspaceSize(0, 4));
        expect(IllegalArgumentException.class,
                () -> AdaptiveChunkQueue.calculateKeyspaceSize(36, -1));
        expect(IllegalArgumentException.class,
                () -> new AdaptiveChunkQueue(-1, 10));
        expect(IllegalArgumentException.class,
                () -> new AdaptiveChunkQueue(10, 0));
        expect(IllegalArgumentException.class,
                () -> new AdaptiveChunkQueue(
                        10, 5, 1, 10, 100, Double.NaN));
        expect(IllegalArgumentException.class,
                () -> new AdaptiveChunkQueue(
                        10, 5, 1, 10, Long.MAX_VALUE, 0.5));
        expect(IllegalArgumentException.class,
                () -> new ChunkRange(-1, 5));
        expect(IllegalArgumentException.class,
                () -> new ChunkRange(5, 4));

        AdaptiveChunkQueue empty = fixedQueue(0, 1);
        check(empty.isComplete(), "Empty keyspace is already complete");
        check(empty.nextChunk("a") == null,
                "Empty keyspace has no work");

        expect(IllegalArgumentException.class,
                () -> empty.nextChunk(" "));
    }

    private static void testLongBoundary() {
        AdaptiveChunkQueue queue = fixedQueue(
                Long.MAX_VALUE, Long.MAX_VALUE - 1);

        equalRange(queue.nextChunk("a"), 0, Long.MAX_VALUE - 1);
        equalRange(queue.nextChunk("b"),
                Long.MAX_VALUE - 1, Long.MAX_VALUE);

        equal(Long.MAX_VALUE, queue.getInFlightCandidates(),
                "Large assignment accounting");

        queue.markComplete(0, Long.MAX_VALUE - 1);
        queue.markComplete(Long.MAX_VALUE - 1, Long.MAX_VALUE);

        check(queue.isComplete(), "Large keyspace should complete");
        equal(Long.MAX_VALUE, queue.getCompletedCandidates(),
                "Large completion accounting");
    }

    private static void testConcurrentScheduling() throws Exception {
        final long total = 100_003;

        AdaptiveChunkQueue queue = fixedQueue(total, 37);
        List<ChunkRange> received =
                Collections.synchronizedList(new ArrayList<>());

        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<?>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < 8; i++) {
                final String workerId = "worker-" + i;

                futures.add(pool.submit(() -> {
                    while (true) {
                        ChunkRange range = queue.nextChunk(workerId);

                        if (range == null) {
                            return;
                        }

                        received.add(range);

                        check(queue.markComplete(
                                        workerId, range.start, range.end),
                                "Assigned range must complete");
                    }
                }));
            }

            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            check(pool.awaitTermination(10, TimeUnit.SECONDS),
                    "Test executor should terminate");
        }

        received.sort(Comparator.comparingLong(range -> range.start));

        long expectedStart = 0;

        for (ChunkRange range : received) {
            equal(expectedStart, range.start,
                    "No gaps or overlapping assignments");
            check(range.end > range.start,
                    "Issued ranges must not be empty");
            expectedStart = range.end;
        }

        equal(total, expectedStart, "Full keyspace coverage");
        equal(total, queue.getCompletedCandidates(), "Completed");
        equal(0, queue.getInFlightCandidates(), "In flight");
        equal(0, queue.getUnassignedCandidates(), "Unassigned");
        check(queue.isComplete(), "Concurrent run should complete");
    }

    private static AdaptiveChunkQueue fixedQueue(
            long total,
            long chunkSize) {

        return new AdaptiveChunkQueue(
                total, chunkSize, chunkSize, chunkSize,
                1_000, 0.5);
    }

    private static void equalRange(
            ChunkRange actual,
            long start,
            long end) {

        check(actual != null, "Expected a range");
        equal(start, actual.start, "Range start");
        equal(end, actual.end, "Range end");
    }

    private static void equal(
            long expected,
            long actual,
            String description) {

        check(expected == actual,
                description + ": expected " + expected
                        + ", got " + actual);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void expect(
            Class<? extends Throwable> expected,
            Runnable operation) {

        try {
            operation.run();
        } catch (Throwable failure) {
            if (expected.isInstance(failure)) {
                return;
            }

            throw new AssertionError(
                    "Expected " + expected.getSimpleName()
                            + ", got " + failure,
                    failure);
        }

        throw new AssertionError(
                "Expected " + expected.getSimpleName());
    }
}
