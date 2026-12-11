package common;

import java.util.Objects;

public class ChunkRange {
    public final long start;
    public final long end;

    public ChunkRange(long start, long end) {
        if (start < 0 || end < start) {
            throw new IllegalArgumentException(
                    "Expected 0 <= start <= end");
        }
        this.start = start;
        this.end = end;
    }

    public long size() {
        return end - start;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ChunkRange)) {
            return false;
        }
        ChunkRange that = (ChunkRange) other;
        return start == that.start && end == that.end;
    }

    @Override
    public int hashCode() {
        return Objects.hash(start, end);
    }

    @Override
    public String toString() {
        return "[" + start + ", " + end + ")";
    }
}
