package contracts;

import common.ChunkRange;

public interface ChunkQueue {
    /**
     * Returns the next unassigned range, marking it assigned, or null if keyspace
     * exhausted.
     */
    ChunkRange nextChunk(String workerId);

    /** Marks a previously assigned range as completed (no match found). */
    void markComplete(long start, long end);

    /** Re-queues a range whose owning worker timed out or disconnected. */
    void requeue(long start, long end);
}