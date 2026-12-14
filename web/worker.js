/* Web Worker: search [start, end) for a SHA-256 match.
 * Yields every BATCH candidates so an "abort" message can be handled.
 */
importScripts("sha256.js");

const BATCH = 20000;
let aborted = false;

function indexToString(index, charset, length) {
    const base = charset.length;
    const chars = new Array(length);
    let value = index;
    for (let pos = length - 1; pos >= 0; pos--) {
        chars[pos] = charset.charAt(value % base);
        value = Math.floor(value / base);
    }
    return chars.join("");
}

self.onmessage = (event) => {
    const msg = event.data;

    if (msg.type === "abort") {
        aborted = true;
        return;
    }
    if (msg.type !== "search") {
        return;
    }

    aborted = false;
    const target = String(msg.targetHash).toLowerCase();
    let index = msg.start;

    (function step() {
        if (aborted) {
            self.postMessage({ type: "aborted" });
            return;
        }

        let processed = 0;
        while (index < msg.end) {
            if (aborted) {
                self.postMessage({ type: "aborted" });
                return;
            }

            const candidate = indexToString(index, msg.charset, msg.length);
            if (sha256Hex(strToBytesUtf8(candidate)) === target) {
                self.postMessage({ type: "found", password: candidate });
                return;
            }

            index++;
            if (++processed >= BATCH) {
                break;
            }
        }

        if (index >= msg.end) {
            self.postMessage({ type: "done" });
            return;
        }

        setTimeout(step, 0);
    })();
};
