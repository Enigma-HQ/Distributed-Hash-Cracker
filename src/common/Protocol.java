package common;

/**
 * Shared wire protocol between coordinator and workers.
 *
 * Worker -> Coordinator: REGISTER, DONE, FOUND, HEARTBEAT
 * Coordinator -> Worker: REGISTERED, JOB, CHUNK, ABORT
 *
 * All messages are single-line, whitespace-separated tokens. The charset is
 * required to be whitespace-free so it round-trips as one token.
 */
public final class Protocol {

    public static final String REGISTER = "REGISTER";
    public static final String REGISTERED = "REGISTERED";
    public static final String JOB = "JOB";
    public static final String CHUNK = "CHUNK";
    public static final String DONE = "DONE";
    public static final String FOUND = "FOUND";
    public static final String ABORT = "ABORT";
    public static final String HEARTBEAT = "HEARTBEAT";
    public static final String INFO = "INFO";
    public static final String STATUS = "STATUS";

    private Protocol() {
    }

    public static String register(String workerId, int cores) {
        return REGISTER + " " + workerId + " " + cores;
    }

    public static String job(String targetHash, String charset, int length) {
        return JOB + " " + targetHash + " " + charset + " " + length;
    }

    public static String chunk(long start, long end) {
        return CHUNK + " " + start + " " + end;
    }

    public static String done(String workerId, long start, long end) {
        return DONE + " " + workerId + " " + start + " " + end;
    }

    public static String found(String workerId, String plaintext) {
        return FOUND + " " + workerId + " " + plaintext;
    }

    public static String heartbeat(String workerId) {
        return HEARTBEAT + " " + workerId;
    }

    public static String[] tokenize(String line) {
        return line.trim().split("\\s+");
    }
}
