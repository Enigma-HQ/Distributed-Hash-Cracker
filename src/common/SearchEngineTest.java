package common;

import contracts.SearchEngine;
import engine.SearchEngineImpl;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

import java.security.MessageDigest;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

public class SearchEngineTest {

    private static final String CHARSET = "abcdefghijklmnopqrstuvwxyz";
    private static final int LENGTH = 4;
    private static final SearchEngine engine = new SearchEngineImpl();

    private static String hashOfIndex(long index) throws Exception {
        String candidate = HashUtil.indexToString(index, CHARSET, LENGTH);
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] bytes = md.digest(candidate.getBytes("UTF-8"));
        return HashUtil.bytesToHex(bytes);
    }

    // Small helper so every test prints in the same shape.
    private static void printHeader(String vectorName) {
        System.out.println();
        System.out.println("===== " + vectorName + " =====");
    }

    @Test
    @Timeout(10)
    void vector1_matchAtStartOfRange() throws Exception {
        printHeader("Vector 1: match at start of range");
        long rangeStart = 0;
        long rangeEnd = 100_000;
        long matchIndex = rangeStart;

        String targetHash = hashOfIndex(matchIndex);
        String expectedCandidate = HashUtil.indexToString(matchIndex, CHARSET, LENGTH);

        System.out.println("Range: [" + rangeStart + ", " + rangeEnd + ")");
        System.out.println("Planted match at index: " + matchIndex);
        System.out.println("Expected candidate string: " + expectedCandidate);
        System.out.println("Target hash: " + targetHash);

        long t0 = System.nanoTime();
        Optional<String> result = engine.search(
                rangeStart, rangeEnd, 4, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        System.out.println("Engine returned: " + result + "  (took " + elapsedMs + " ms)");

        assertTrue(result.isPresent(), "Expected a match when the target is at range start");
        assertEquals(expectedCandidate, result.get());
        System.out.println("Assertions passed: result present AND matches expected candidate.");
    }

    @Test
    @Timeout(10)
    void vector2_matchAtEndOfRange() throws Exception {
        printHeader("Vector 2: match at end of range");
        long rangeStart = 0;
        long rangeEnd = 100_000;
        long matchIndex = rangeEnd - 1;

        String targetHash = hashOfIndex(matchIndex);
        String expectedCandidate = HashUtil.indexToString(matchIndex, CHARSET, LENGTH);

        System.out.println("Range: [" + rangeStart + ", " + rangeEnd + ")");
        System.out.println("Planted match at index: " + matchIndex + " (last valid index, end is exclusive)");
        System.out.println("Expected candidate string: " + expectedCandidate);
        System.out.println("Target hash: " + targetHash);

        long t0 = System.nanoTime();
        Optional<String> result = engine.search(
                rangeStart, rangeEnd, 4, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        System.out.println("Engine returned: " + result + "  (took " + elapsedMs + " ms)");

        assertTrue(result.isPresent(), "Expected a match when the target is at range end");
        assertEquals(expectedCandidate, result.get());
        System.out.println("Assertions passed: result present AND matches expected candidate.");
    }

    @Test
    @Timeout(10)
    void vector3_matchInMiddleOfRange() throws Exception {
        printHeader("Vector 3: match in middle of range");
        long rangeStart = 0;
        long rangeEnd = 100_000;
        long matchIndex = 54_321;

        String targetHash = hashOfIndex(matchIndex);
        String expectedCandidate = HashUtil.indexToString(matchIndex, CHARSET, LENGTH);

        System.out.println("Range: [" + rangeStart + ", " + rangeEnd + ")");
        System.out.println("Planted match at index: " + matchIndex + " (arbitrary mid-range value)");
        System.out.println("Expected candidate string: " + expectedCandidate);
        System.out.println("Target hash: " + targetHash);

        long t0 = System.nanoTime();
        Optional<String> result = engine.search(
                rangeStart, rangeEnd, 4, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        System.out.println("Engine returned: " + result + "  (took " + elapsedMs + " ms)");

        assertTrue(result.isPresent(), "Expected a match when the target is mid-range");
        assertEquals(expectedCandidate, result.get());
        System.out.println("Assertions passed: result present AND matches expected candidate.");
    }

    @Test
    @Timeout(10)
    void vector4_exhaustionReturnsEmptyCleanly() throws Exception {
        printHeader("Vector 4: exhaustion case (no match in range)");
        long rangeStart = 0;
        long rangeEnd = 10_000;
        long outOfRangeIndex = 50_000;
        String targetHash = hashOfIndex(outOfRangeIndex);

        System.out.println("Range being scanned: [" + rangeStart + ", " + rangeEnd + ")");
        System.out.println("Target hash corresponds to index " + outOfRangeIndex + " (OUTSIDE scanned range)");
        System.out.println("Target hash: " + targetHash);
        System.out.println("Expecting the full range to be exhausted with no match...");

        long t0 = System.nanoTime();
        Optional<String> result = engine.search(
                rangeStart, rangeEnd, 4, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        System.out.println("Engine returned: " + result + "  (took " + elapsedMs + " ms)");
        System.out.println("(No hang, no deadlock -- it scanned all " + (rangeEnd - rangeStart) + " candidates and returned cleanly.)");

        assertTrue(result.isEmpty(), "Expected empty result when no candidate in range matches");
        System.out.println("Assertions passed: result is empty, as expected.");
    }

    @Test
    @Timeout(10)
    void vector5_singleThreadAndMultiThreadAgree() throws Exception {
        printHeader("Vector 5: single-thread vs multi-thread agreement");
        long rangeStart = 0;
        long rangeEnd = 200_000;
        long matchIndex = 123_456;

        String targetHash = hashOfIndex(matchIndex);
        String expectedCandidate = HashUtil.indexToString(matchIndex, CHARSET, LENGTH);

        System.out.println("Range: [" + rangeStart + ", " + rangeEnd + ")");
        System.out.println("Planted match at index: " + matchIndex);
        System.out.println("Expected candidate string: " + expectedCandidate);
        System.out.println("Target hash: " + targetHash);

        long t0 = System.nanoTime();
        Optional<String> singleThreadResult = engine.search(
                rangeStart, rangeEnd, 1, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long singleMs = (System.nanoTime() - t0) / 1_000_000;
        System.out.println("1-thread result:  " + singleThreadResult + "  (took " + singleMs + " ms)");

        long t1 = System.nanoTime();
        Optional<String> multiThreadResult = engine.search(
                rangeStart, rangeEnd, 8, targetHash, CHARSET, LENGTH, new AtomicBoolean(false));
        long multiMs = (System.nanoTime() - t1) / 1_000_000;
        System.out.println("8-thread result:  " + multiThreadResult + "  (took " + multiMs + " ms)");

        assertEquals(Optional.of(expectedCandidate), singleThreadResult,
                "Single-threaded search should find the known match");
        assertEquals(Optional.of(expectedCandidate), multiThreadResult,
                "Multi-threaded search should find the SAME match as single-threaded");
        System.out.println("Assertions passed: both configurations agree on the same candidate.");
    }

    @Test
    @Timeout(2)
    void bonus_abortFlagAlreadyTrueReturnsEmptyPromptly() throws Exception {
        printHeader("Bonus: abort flag already true before search starts");
        long rangeStart = 0;
        long rangeEnd = 400_000;
        long matchIndex = 200_000;

        String targetHash = hashOfIndex(matchIndex);
        AtomicBoolean abortFlag = new AtomicBoolean(true);

        System.out.println("Range: [" + rangeStart + ", " + rangeEnd + ")  -- a REAL match exists at index " + matchIndex);
        System.out.println("abortFlag is set to TRUE before search() is even called.");
        System.out.println("Expecting an almost-instant empty return, NOT a full scan.");

        long t0 = System.nanoTime();
        Optional<String> result = engine.search(
                rangeStart, rangeEnd, 4, targetHash, CHARSET, LENGTH, abortFlag);
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        System.out.println("Engine returned: " + result + "  (took " + elapsedMs + " ms)");

        assertTrue(result.isEmpty(), "Pre-aborted search must return empty, not find the match");
        System.out.println("Assertions passed: returned empty promptly despite a real match existing in range.");
    }
}