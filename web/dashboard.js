/* Live dashboard: polls /api/status and renders devices + throughput. */
(function () {
    "use strict";

    const $ = (id) => document.getElementById(id);

    const fmtRate = (n) => {
        if (!n || n < 1) return "0 H/s";
        if (n >= 1e9) return (n / 1e9).toFixed(2) + " GH/s";
        if (n >= 1e6) return (n / 1e6).toFixed(2) + " MH/s";
        if (n >= 1e3) return (n / 1e3).toFixed(2) + " kH/s";
        return Math.round(n) + " H/s";
    };

    const fmtElapsed = (ms) => {
        if (!ms || ms < 0) return "0.0 s";
        const s = ms / 1000;
        if (s < 60) return s.toFixed(1) + " s";
        const m = Math.floor(s / 60);
        return m + "m " + (s - m * 60).toFixed(1) + "s";
    };

    const fmtPct = (p) => {
        if (p === 0) return "0%";
        if (p < 0.01) return p.toFixed(4) + "%";
        if (p < 1) return p.toFixed(3) + "%";
        return p.toFixed(2) + "%";
    };

    const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    }[c]));

    function healthFor(ageMs) {
        if (ageMs < 2500) return ["healthy", "healthy"];
        if (ageMs < 5000) return ["slow", "slow"];
        return ["dead", "silent"];
    }

    function render(s) {
        $("error").textContent = "";

        const devices = s.devices || [];
        const aggregate = devices.reduce((sum, d) => sum + (d.throughput || 0), 0);
        const pct = s.total > 0 ? (s.completed / s.total) * 100 : 0;

        $("devices").textContent = devices.length;
        $("elapsed").textContent = fmtElapsed(s.elapsedMs) + (s.running ? "" : " ✓");
        $("agg").textContent = fmtRate(aggregate);
        $("pct").textContent = fmtPct(pct);
        $("done").textContent = (s.completed || 0).toLocaleString() + " / " + (s.total || 0).toLocaleString();
        $("found").textContent = s.found || "—";
        $("bar").style.width = Math.min(100, pct) + "%";

        $("rows").innerHTML = devices.map((d) => {
            const [cls, label] = healthFor(d.lastHeartbeatMs || 0);
            const chunk = d.start >= 0
                ? "[" + d.start + ", " + d.end + ")"
                : "idle";
            return "<tr>"
                + "<td>" + esc(d.id) + "</td>"
                + "<td>" + esc(d.ip) + "</td>"
                + "<td>" + esc(d.cores) + "</td>"
                + '<td><span class="dot ' + cls + '"></span>' + label + "</td>"
                + "<td>" + esc(chunk) + "</td>"
                + "<td>" + fmtRate(d.throughput) + "</td>"
                + "</tr>";
        }).join("");
    }

    async function tick() {
        try {
            const res = await fetch("/api/status", { cache: "no-store" });
            if (!res.ok) throw new Error("HTTP " + res.status);
            render(await res.json());
        } catch (e) {
            $("error").textContent = "Coordinator not reachable (" + e.message + ")";
        }
    }

    tick();
    setInterval(tick, 1000);
})();
