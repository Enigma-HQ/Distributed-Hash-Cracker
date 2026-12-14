package common;

// protocol message parsing and validation

public final class ProtocolParser {

    private ProtocolParser() {
    }

    public static String[] parse(String message) {

        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("Empty message");
        }

        String[] parts = message.trim().split("\\s+");

        switch (parts[0]) {

            case Protocol.REGISTER:
                require(parts, 3, "REGISTER <workerId> <cores>");
                parseInt(parts[2], "cores");
                break;

            case Protocol.JOB:
                require(parts, 4, "JOB <targetHash> <charset> <length>");
                parseInt(parts[3], "length");
                break;

            case Protocol.CHUNK:
                require(parts, 3, "CHUNK <start> <end>");
                parseLong(parts[1], "start");
                parseLong(parts[2], "end");
                break;

            case Protocol.DONE:
                require(parts, 4, "DONE <workerId> <start> <end>");
                parseLong(parts[2], "start");
                parseLong(parts[3], "end");
                break;

            case Protocol.FOUND:
                require(parts, 3, "FOUND <workerId> <plaintext>");
                break;

            case Protocol.HEARTBEAT:
                require(parts, 2, "HEARTBEAT <workerId>");
                break;

            case Protocol.ABORT:
                require(parts, 1, "ABORT");
                break;

            case Protocol.INFO:
                // Accept the old 4-token form (with a trailing host) so a
                // stale gateway process doesn't break device IP reporting.
                if (parts.length != 3 && parts.length != 4) {
                    throw new IllegalArgumentException(
                            "Expected: INFO <workerId> <ip>");
                }
                break;

            case Protocol.STATUS:
                require(parts, 1, "STATUS");
                break;

            default:
                throw new IllegalArgumentException(
                        "Unknown message type: " + parts[0]);
        }

        return parts;
    }

    private static void require(String[] parts, int count, String usage) {
        if (parts.length != count) {
            throw new IllegalArgumentException("Expected: " + usage);
        }
    }

    private static void parseInt(String value, String field) {
        try {
            Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + field + ": " + value);
        }
    }

    private static void parseLong(String value, String field) {
        try {
            Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + field + ": " + value);
        }
    }
}
