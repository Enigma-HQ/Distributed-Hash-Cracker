package contracts;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

public interface SearchEngine {
    /**
     * Searches index range [start, end) for a candidate whose SHA-256 matches targetHash.
     * Internally splits the range across numThreads threads.
     * Checks abortFlag periodically and returns Optional.empty() promptly if it becomes true.
     */
    Optional<String> search(long start, long end, int numThreads,
                             String targetHash, String charset, int length,
                             AtomicBoolean abortFlag);
}