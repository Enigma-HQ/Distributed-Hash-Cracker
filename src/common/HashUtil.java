package common;

public class HashUtil {

    public static String indexToString(long index, String charset, int length) {
        int base = charset.length();

        long totalSpace = safePow(base, length);
        if (index < 0 || index >= totalSpace) {
            throw new IllegalArgumentException(
                    "index " + index + " out of range [0, " + totalSpace
                            + ") for base=" + base + ", length=" + length);
        }

        char[] buf = new char[length];


        for (int pos = length - 1; pos >= 0; pos--) {
            int digit = (int) (index % base);
            buf[pos] = charset.charAt(digit);
            index = index / base;
        }

        return new String(buf);
    }

    private static long safePow(int base, int exp) {
        long result = 1;
        for (int i = 0; i < exp; i++) {
            long next = result * base;
            if (result != 0 && next / base != result) {
                throw new ArithmeticException(
                        "base^exp overflows long: base=" + base + ", exp=" + exp);
            }
            result = next;
        }
        return result;
    }


    public static String bytesToHex(byte[] bytes) {
        final char[] HEX = "0123456789abcdef".toCharArray();
        char[] out = new char[bytes.length * 2];

        for (int i = 0; i < bytes.length; i++) {

            int v = bytes[i] & 0xFF;

            out[i * 2]     = HEX[v >>> 4];
            out[i * 2 + 1] = HEX[v & 0x0F];
        }

        return new String(out);
    }
}
