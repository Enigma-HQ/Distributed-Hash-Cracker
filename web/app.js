/* Browser worker: speaks the coordinator protocol directly over the gateway. */
const id = "web-" + Math.random().toString(36).slice(2, 8);
const cores = Math.max(1, parseInt(new URLSearchParams(location.search).get("cores"), 10) || 2);

const statusEl = document.getElementById("status");
const resultEl = document.getElementById("result");
const logEl = document.getElementById("log");

let job = null;
let active = null;
const workers = [];

function log(text) {
    const line = document.createElement("div");
    line.textContent = text;
    logEl.appendChild(line);
    logEl.scrollTop = logEl.scrollHeight;
}

function send(line) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(line);
    }
}

const ws = new WebSocket("ws://" + location.hostname + ":8765");

ws.onopen = () => {
    for (let i = 0; i < cores; i++) {
        const worker = new Worker("worker.js");
        worker.onmessage = (event) => onWorkerMessage(event.data);
        workers.push(worker);
    }
    send("REGISTER " + id + " " + cores);
    setInterval(() => send("HEARTBEAT " + id), 1000);
    statusEl.textContent = "Connected as " + id + " (" + cores + " threads)";
};

ws.onclose = () => {
    statusEl.textContent = "Disconnected";
    workers.forEach((worker) => worker.terminate());
};

ws.onmessage = (event) => {
    const parts = event.data.split(/\s+/);
    switch (parts[0]) {
        case "REGISTERED":
            log("registered");
            break;
        case "JOB":
            job = { targetHash: parts[1], charset: parts[2], length: parseInt(parts[3], 10) };
            log("job: length=" + job.length + ", charset size=" + job.charset.length);
            break;
        case "CHUNK":
            runChunk(parseInt(parts[1], 10), parseInt(parts[2], 10));
            break;
        case "ABORT":
            active = null;
            workers.forEach((worker) => worker.postMessage({ type: "abort" }));
            log("abort");
            ws.close();
            break;
        default:
            log("coordinator: " + event.data);
    }
};

function runChunk(start, end) {
    if (!job) {
        return;
    }

    active = { start: start, end: end, pending: 0, finished: false };

    const n = workers.length;
    const size = end - start;
    const base = Math.floor(size / n);
    const remainder = size % n;
    let cursor = start;

    for (let i = 0; i < n; i++) {
        const length = base + (i < remainder ? 1 : 0);
        if (length <= 0) {
            continue;
        }
        active.pending++;
        workers[i].postMessage({
            type: "search",
            start: cursor,
            end: cursor + length,
            targetHash: job.targetHash,
            charset: job.charset,
            length: job.length
        });
        cursor += length;
    }

    if (active.pending === 0) {
        active.finished = true;
        send("DONE " + id + " " + start + " " + end);
    }
}

function onWorkerMessage(data) {
    if (!active || active.finished) {
        return;
    }

    if (data.type === "found") {
        active.finished = true;
        workers.forEach((worker) => worker.postMessage({ type: "abort" }));
        send("FOUND " + id + " " + data.password);
        resultEl.textContent = "Password found: " + data.password;
        log("FOUND " + data.password);
    } else if (data.type === "done") {
        active.pending--;
        if (active.pending <= 0) {
            active.finished = true;
            send("DONE " + id + " " + active.start + " " + active.end);
        }
    }
}
