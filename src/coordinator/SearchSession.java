package coordinator;

import common.ChunkRange;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class SearchSession {

    private final AdaptiveChunkQueue queue;
    private final String targetHash;
    private final String charset;
    private final int length;

    private final AtomicReference<String> foundPassword = new AtomicReference<>();
    private final AtomicBoolean finished = new AtomicBoolean(false);

    private final AtomicLong startedAtNanos = new AtomicLong();
    private final AtomicLong finishedAtNanos = new AtomicLong();

    public SearchSession(String targetHash, String charset, int length,
            long initialChunkSize) {
        this.targetHash = targetHash;
        this.charset = charset;
        this.length = length;

        long keyspace = AdaptiveChunkQueue.calculateKeyspaceSize(
                charset.length(), length);

        // fixed size for testing
        long fixed = Long.getLong("chunk.fixed", 0L);
        this.queue = fixed > 0L
                ? new AdaptiveChunkQueue(keyspace, fixed, fixed, fixed, 1_000L, 0.5)
                : new AdaptiveChunkQueue(keyspace, initialChunkSize);
    }

    // Returns the next range for this worker
    public synchronized ChunkRange assign(String workerId) {
        if (finished.get() || foundPassword.get() != null) {
            return null;
        }
        ChunkRange range = queue.nextChunk(workerId);
        if (range != null && startedAtNanos.get() == 0) {
            startedAtNanos.set(System.nanoTime());
        }
        return range;
    }

    // Marks a worker's range complete. Returns false if it did not own it
    public synchronized boolean complete(String workerId, long start, long end) {
        boolean accepted = queue.markComplete(workerId, start, end);
        if (accepted && queue.isComplete()) {
            finished.set(true);
            stopClock();
        }
        return accepted;
    }

    // Requeues whatever range was assigned to this worker
    public synchronized void requeueWorker(String workerId) {
        queue.requeueWorker(workerId);
    }

    // records the discovered password and stops the session
    public boolean tryFound(String password) {
        if (foundPassword.compareAndSet(null, password)) {
            finished.set(true);
            stopClock();
            return true;
        }
        return false;
    }

    private void stopClock() {
        finishedAtNanos.compareAndSet(0L, System.nanoTime());
    }

    public long getElapsedMillis() {
        long start = startedAtNanos.get();
        if (start == 0L) {
            return 0L;
        }
        long end = finishedAtNanos.get();
        if (end == 0L) {
            end = System.nanoTime();
        }
        return Math.max(0L, (end - start) / 1_000_000L);
    }

    public boolean isRunning() {
        return startedAtNanos.get() != 0L && finishedAtNanos.get() == 0L;
    }

    public String getTargetHash() {
        return targetHash;
    }

    public String getCharset() {
        return charset;
    }

    public int getLength() {
        return length;
    }

    public boolean isFinished() {
        return finished.get() || queue.isComplete();
    }

    public boolean isComplete() {
        return queue.isComplete();
    }

    public String getFoundPassword() {
        return foundPassword.get();
    }

    public long getTotalCandidates() {
        return queue.getTotalCandidates();
    }

    public long getCompletedCandidates() {
        return queue.getCompletedCandidates();
    }

    public long getInFlightCandidates() {
        return queue.getInFlightCandidates();
    }

    public ChunkRange getAssignment(String workerId) {
        return queue.getAssignment(workerId);
    }

    public synchronized double getWorkerThroughput(String workerId) {
        return queue.getWorkerThroughputCandidatesPerSecond(workerId);
    }
}
