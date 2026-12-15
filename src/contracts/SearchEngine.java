package contracts;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

public interface SearchEngine {

    Optional<String> search(long start, long end, int numThreads,
            String targetHash, String charset, int length,
            AtomicBoolean abortFlag);
}