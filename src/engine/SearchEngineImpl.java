package engine;

import common.HashUtil;
import contracts.SearchEngine;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

public class SearchEngineImpl implements SearchEngine {


    private static final long ABORT_CHECK_INTERVAL = 100_000;

    @Override
    public Optional<String> search(long start, long end, int numThreads,
                                   String targetHash, String charset, int length,
                                   AtomicBoolean abortFlag) {
        if (numThreads <= 1) {

            return searchSequential(start, end, targetHash, charset, length, abortFlag::get);
        }


        AtomicBoolean foundOrAborted = new AtomicBoolean(false);

        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        List<Future<Optional<String>>> futures = new ArrayList<>();

        try {
            long rangeSize = end - start;
            long chunkSize = rangeSize / numThreads;

            long remainder = rangeSize % numThreads;

            long chunkStart = start;
            for (int t = 0; t < numThreads; t++) {
                long thisChunkSize = chunkSize + (t < remainder ? 1 : 0);
                long chunkEnd = chunkStart + thisChunkSize;

                final long fStart = chunkStart;
                final long fEnd = chunkEnd;

                Callable<Optional<String>> task = () -> {

                    BooleanSupplier combinedFlag =
                            () -> abortFlag.get() || foundOrAborted.get();

                    Optional<String> result = searchSequential(
                            fStart, fEnd, targetHash, charset, length, combinedFlag);

                    if (result.isPresent()) {
                        foundOrAborted.set(true);
                    }
                    return result;
                };

                futures.add(pool.submit(task));
                chunkStart = chunkEnd;
            }

            Optional<String> finalResult = Optional.empty();
            for (Future<Optional<String>> future : futures) {
                try {
                    Optional<String> r = future.get();
                    if (r.isPresent()) {
                        finalResult = r;
                    }
                } catch (Exception e) {

                    throw new RuntimeException("Search worker failed", e);
                }
            }

            return finalResult;

        } finally {

            pool.shutdownNow();
        }
    }


    static Optional<String> searchSequential(long start, long end,
                                             String targetHash, String charset,
                                             int length, BooleanSupplier abortFlag) {

        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {

            throw new IllegalStateException("SHA-256 not available", e);
        }


        long sinceLastCheck = ABORT_CHECK_INTERVAL;

        for (long index = start; index < end; index++) {
            if (sinceLastCheck >= ABORT_CHECK_INTERVAL) {
                if (abortFlag.getAsBoolean()) {
                    return Optional.empty();
                }
                sinceLastCheck = 0;
            }
            sinceLastCheck++;

            String candidate = HashUtil.indexToString(index, charset, length);


            byte[] hashBytes = digest.digest(candidate.getBytes(StandardCharsets.UTF_8));
            String hashHex = HashUtil.bytesToHex(hashBytes);

            if (hashHex.equalsIgnoreCase(targetHash)) {
                return Optional.of(candidate);
            }
        }


        return Optional.empty();
    }
}