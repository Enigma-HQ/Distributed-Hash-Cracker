package coordinator;

import common.ChunkRange;
import contracts.ChunkQueue;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

public final class AdaptiveChunkQueue implements ChunkQueue {

    private static final class Assignment {
        private final String workerId;
        private final long startedAtNanos;

        private Assignment(String workerId, long startedAtNanos) {
            this.workerId = workerId;
            this.startedAtNanos = startedAtNanos;
        }
    }

    private final long totalCandidates;
    private final long initialChunkSize;
    private final long minChunkSize;
    private final long maxChunkSize;
    private final long targetDurationNanos;
    private final double smoothingFactor;
    private final LongSupplier clock;

    
    private long nextUnissued;

    private long completedCandidates;
    private long inFlightCandidates;

    private final Deque<ChunkRange> retryQueue = new ArrayDeque<>();

    private final Map<ChunkRange, Assignment> assignments =
            new HashMap<>();

    private final Map<String, ChunkRange> workerAssignments =
            new HashMap<>();

    
    private final Map<String, Double> workerThroughput =
            new HashMap<>();

    
    public AdaptiveChunkQueue(long totalCandidates, long initialChunkSize) {
        this(
                totalCandidates,
                initialChunkSize,
                1,
                defaultMaximum(initialChunkSize),
                1_000,
                0.5
        );
    }

    
    public AdaptiveChunkQueue(
            long totalCandidates,
            long initialChunkSize,
            long minChunkSize,
            long maxChunkSize,
            long targetDurationMillis,
            double smoothingFactor) {

        this(
                totalCandidates,
                initialChunkSize,
                minChunkSize,
                maxChunkSize,
                targetDurationMillis,
                smoothingFactor,
                System::nanoTime
        );
    }

    
    AdaptiveChunkQueue(
            long totalCandidates,
            long initialChunkSize,
            long minChunkSize,
            long maxChunkSize,
            long targetDurationMillis,
            double smoothingFactor,
            LongSupplier clock) {

        if (totalCandidates < 0) {
            throw new IllegalArgumentException(
                    "totalCandidates must be non-negative");
        }

        if (minChunkSize <= 0
                || maxChunkSize < minChunkSize
                || initialChunkSize < minChunkSize
                || initialChunkSize > maxChunkSize) {
            throw new IllegalArgumentException(
                    "Expected 0 < min <= initial <= max");
        }

        if (targetDurationMillis <= 0
                || targetDurationMillis > Long.MAX_VALUE / 1_000_000L) {
            throw new IllegalArgumentException(
                    "targetDurationMillis is outside the supported range");
        }

        if (!Double.isFinite(smoothingFactor)
                || smoothingFactor <= 0.0
                || smoothingFactor > 1.0) {
            throw new IllegalArgumentException(
                    "smoothingFactor must be in (0, 1]");
        }

        this.totalCandidates = totalCandidates;
        this.initialChunkSize = initialChunkSize;
        this.minChunkSize = minChunkSize;
        this.maxChunkSize = maxChunkSize;
        this.targetDurationNanos =
                targetDurationMillis * 1_000_000L;
        this.smoothingFactor = smoothingFactor;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    
    public static long calculateKeyspaceSize(
            int charsetSize,
            int passwordLength) {

        if (charsetSize <= 0) {
            throw new IllegalArgumentException(
                    "charsetSize must be positive");
        }

        if (passwordLength < 0) {
            throw new IllegalArgumentException(
                    "passwordLength must be non-negative");
        }

        if (charsetSize == 1) {
            return 1;
        }

        long result = 1;

        try {
            for (int i = 0; i < passwordLength; i++) {
                result = Math.multiplyExact(result, (long) charsetSize);
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    "Keyspace exceeds Long.MAX_VALUE", overflow);
        }

        return result;
    }

    @Override
    public synchronized ChunkRange nextChunk(String workerId) {
        validateWorkerId(workerId);

        if (workerAssignments.containsKey(workerId)) {
            throw new IllegalStateException(
                    "Worker already has an assignment: " + workerId);
        }

        ChunkRange range;

        if (!retryQueue.isEmpty()) {
            
            range = retryQueue.removeFirst();
        } else {
            if (nextUnissued == totalCandidates) {
                return null;
            }

            long remaining = totalCandidates - nextUnissued;
            long size = Math.min(
                    recommendedChunkSize(workerId), remaining);

            
            long end = nextUnissued + size;
            range = new ChunkRange(nextUnissued, end);
            nextUnissued = end;
        }

        assignments.put(
                range, new Assignment(workerId, clock.getAsLong()));
        workerAssignments.put(workerId, range);
        inFlightCandidates += range.size();

        return range;
    }

    @Override
    public synchronized void markComplete(long start, long end) {
        complete(new ChunkRange(start, end), null);
    }

    
    public synchronized boolean markComplete(
            String workerId,
            long start,
            long end) {

        validateWorkerId(workerId);
        return complete(new ChunkRange(start, end), workerId);
    }

    private boolean complete(
            ChunkRange range,
            String expectedWorkerId) {

        Assignment assignment = assignments.get(range);

        if (assignment == null) {
            return false;
        }

        if (expectedWorkerId != null
                && !expectedWorkerId.equals(assignment.workerId)) {
            return false;
        }

        long elapsedNanos =
                clock.getAsLong() - assignment.startedAtNanos;

        
        elapsedNanos = Math.max(1L, elapsedNanos);

        double sample =
                (double) range.size() / (double) elapsedNanos;

        Double previous = workerThroughput.get(assignment.workerId);

        double updated = previous == null
                ? sample
                : smoothingFactor * sample
                    + (1.0 - smoothingFactor) * previous;

        workerThroughput.put(assignment.workerId, updated);

        assignments.remove(range);
        workerAssignments.remove(assignment.workerId);
        inFlightCandidates -= range.size();
        completedCandidates += range.size();

        return true;
    }

    @Override
    public synchronized void requeue(long start, long end) {
        requeueRange(new ChunkRange(start, end), null);
    }

    
    public synchronized boolean requeue(
            String workerId,
            long start,
            long end) {

        validateWorkerId(workerId);
        return requeueRange(
                new ChunkRange(start, end), workerId);
    }

    
    public synchronized boolean requeueWorker(String workerId) {
        validateWorkerId(workerId);

        ChunkRange range = workerAssignments.get(workerId);

        return range != null && requeueRange(range, workerId);
    }

    private boolean requeueRange(
            ChunkRange range,
            String expectedWorkerId) {

        Assignment assignment = assignments.get(range);

        if (assignment == null) {
            return false;
        }

        if (expectedWorkerId != null
                && !expectedWorkerId.equals(assignment.workerId)) {
            return false;
        }

        assignments.remove(range);
        workerAssignments.remove(assignment.workerId);
        inFlightCandidates -= range.size();
        retryQueue.addLast(range);

        return true;
    }

    public synchronized ChunkRange getAssignment(String workerId) {
        validateWorkerId(workerId);
        return workerAssignments.get(workerId);
    }

   
    public synchronized boolean isComplete() {
        return completedCandidates == totalCandidates;
    }

    public long getTotalCandidates() {
        return totalCandidates;
    }

    public synchronized long getCompletedCandidates() {
        return completedCandidates;
    }

    public synchronized long getInFlightCandidates() {
        return inFlightCandidates;
    }

    
    public synchronized long getUnassignedCandidates() {
        return totalCandidates
                - completedCandidates
                - inFlightCandidates;
    }

    public synchronized int getInFlightChunkCount() {
        return assignments.size();
    }

    public synchronized int getRetryChunkCount() {
        return retryQueue.size();
    }

    public synchronized long getRecommendedChunkSize(String workerId) {
        validateWorkerId(workerId);
        return recommendedChunkSize(workerId);
    }

    /** Smoothed throughput estimate for this worker, in candidates per second. */
    public synchronized double getWorkerThroughputCandidatesPerSecond(String workerId) {
        validateWorkerId(workerId);
        Double throughput = workerThroughput.get(workerId);
        return throughput == null ? 0.0 : throughput * 1_000_000_000.0;
    }

    private long recommendedChunkSize(String workerId) {
        Double throughput = workerThroughput.get(workerId);

        if (throughput == null) {
            return initialChunkSize;
        }

        double estimate = throughput * targetDurationNanos;

        
        if (estimate >= maxChunkSize) {
            return maxChunkSize;
        }

        if (estimate <= minChunkSize) {
            return minChunkSize;
        }

        return Math.max(
                minChunkSize,
                Math.min(maxChunkSize, Math.round(estimate)));
    }

    private static long defaultMaximum(long initialChunkSize) {
        if (initialChunkSize <= 0) {
            throw new IllegalArgumentException(
                    "initialChunkSize must be positive");
        }

        return initialChunkSize > Long.MAX_VALUE / 16L
                ? Long.MAX_VALUE
                : initialChunkSize * 16L;
    }

    private static void validateWorkerId(String workerId) {
        if (workerId == null || workerId.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "workerId must not be blank");
        }
    }
}

