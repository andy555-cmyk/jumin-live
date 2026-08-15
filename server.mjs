/* ============================================================
   주민의견 실시간 대시보드 — 현장 서버
   ------------------------------------------------------------
   · 바깥에서 받아오는 것 없음. Node 만 있으면 돈다 (npm install 불필요)
   · 기기끼리 실시간으로 맞추는 통로는 SSE(서버→기기) + POST(기기→서버)
   · 인터넷이 끊겨도 같은 와이파이면 돈다
   · 모든 기록을 sessions/<방이름>.jsonl 에 그대로 쌓는다 (원본은 안 지운다)

   실행:  node server.mjs            (기본 8080 · https 는 8443)
          node server.mjs 9000       (포트 바꾸기)
   ============================================================ */
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { fileURLToPath } from "node:url";

const DIR = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || process.argv[2] || 8080);
const DATA = process.env.DATA_DIR || path.join(DIR, "sessions");
const PAGE = "index.html";

fs.mkdirSync(DATA, { recursive: true });

/* ---------- 방(세션) 상태 ---------- */
/** rooms: sid -> { ops:[], seq:n, clients:Set<res>, file:WriteStream } */
const rooms = new Map();
const MAX_MEM = 5000;                            // 메모리에 들고 있는 최대 기록 수

function room(sid) {
  let r = rooms.get(sid);
  if (!r) {
    r = { ops: [], seq: 0, clients: new Set(), file: null };
    const f = path.join(DATA, sid.replace(/[^0-9A-Za-z가-힣_-]/g, "_") + ".jsonl");
    // 서버를 다시 켜도 이어서 간다
    if (fs.existsSync(f)) {
      for (const line of fs.readFileSync(f, "utf8").split("\n")) {
        if (!line.trim()) continue;
        try { const o = JSON.parse(line); r.ops.push(o); r.seq = Math.max(r.seq, o.seq || 0); } catch {}
      }
      if (r.ops.length > MAX_MEM) r.ops = r.ops.slice(-MAX_MEM);
    }
    r.file = fs.createWriteStream(f, { flags: "a" });
    rooms.set(sid, r);
  }
  return r;
}

function broadcast(r, ops) {
  const payload = "data: " + JSON.stringify({ ops }) + "\n\n";
  for (const res of r.clients) { try { res.write(payload); } catch {} }
}

/* ---------- 도구 ---------- */
function lanIPs() {
  const out = [];
  for (const list of Object.values(os.networkInterfaces())) {
    for (const n of list || []) {
      if (n.family === "IPv4" && !n.internal) out.push(n.address);
    }
  }
  return out;
}
function json(res, code, obj) {
  const b = Buffer.from(JSON.stringify(obj));
  res.writeHead(code, {
    "content-type": "application/json; charset=utf-8",
    "content-length": b.length,
    "access-control-allow-origin": "*",
    "cache-control": "no-store"
  });
  res.end(b);
}
function readBody(req, limit = 2 * 1024 * 1024) {
  return new Promise((ok, no) => {
    let n = 0; const parts = [];
    req.on("data", c => { n += c.length; if (n > limit) { no(new Error("too big")); req.destroy(); } else parts.push(c); });
    req.on("end", () => ok(Buffer.concat(parts).toString("utf8")));
    req.on("error", no);
  });
}
const MIME = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8", ".json": "application/json; charset=utf-8",
  ".png": "image/png", ".jpg": "image/jpeg", ".svg": "image/svg+xml", ".md": "text/markdown; charset=utf-8" };

/* ---------- 요청 처리 ---------- */
async function handle(req, res) {
  const u = new URL(req.url, "http://x");
  const p = u.pathname;

  if (req.method === "OPTIONS") {
    res.writeHead(204, { "access-control-allow-origin": "*", "access-control-allow-methods": "GET,POST,OPTIONS",
      "access-control-allow-headers": "content-type" });
    return res.end();
  }

  /* 기기 → 서버 : 바뀐 것 보내기 */
  if (p === "/ingest" && req.method === "POST") {
    let body;
    try { body = JSON.parse(await readBody(req)); } catch { return json(res, 400, { error: "bad json" }); }
    const sid = String(body.sid || "기본");
    const r = room(sid);
    const saved = [];
    for (const op of (body.ops || []).slice(0, 500)) {
      if (!op || !op.type || !op.oid) continue;
      op.seq = ++r.seq;
      op.at = op.at || new Date().toISOString();
      r.ops.push(op); saved.push(op);
      r.file.write(JSON.stringify(op) + "\n");
    }
    if (r.ops.length > MAX_MEM) r.ops = r.ops.slice(-MAX_MEM);
    if (saved.length) broadcast(r, saved);
    return json(res, 200, { ok: true, seq: r.seq, saved: saved.length });
  }

  /* 서버 → 기기 : 실시간 흘려보내기 */
  if (p === "/events") {
    const sid = String(u.searchParams.get("sid") || "기본");
    const since = Number(u.searchParams.get("since") || 0);
    const r = room(sid);
    res.writeHead(200, {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "connection": "keep-alive",
      "access-control-allow-origin": "*",
      "x-accel-buffering": "no"
    });
    res.write("retry: 2000\n\n");
    const back = r.ops.filter(o => (o.seq || 0) > since);
    if (back.length) res.write("data: " + JSON.stringify({ ops: back, backfill: true }) + "\n\n");
    r.clients.add(res);
    const ka = setInterval(() => { try { res.write(": ping\n\n"); } catch {} }, 15000);
    req.on("close", () => { clearInterval(ka); r.clients.delete(res); });
    return;
  }

  /* 늦게 들어온 기기가 지금까지 것을 한 번에 받아가기 */
  if (p === "/state") {
    const sid = String(u.searchParams.get("sid") || "기본");
    const since = Number(u.searchParams.get("since") || 0);
    const r = room(sid);
    return json(res, 200, { seq: r.seq, ops: r.ops.filter(o => (o.seq || 0) > since) });
  }

  /* 상태판 */
  if (p === "/health") {
    const rs = [...rooms.entries()].map(([sid, r]) => ({ 방: sid, 기록: r.ops.length, 붙은기기: r.clients.size }));
    if ((req.headers.accept || "").includes("application/json")) return json(res, 200, { ok: true, 방들: rs });
    const body = `<!doctype html><meta charset=utf-8><title>서버 상태</title>
<style>body{background:#0d1117;color:#e8edf3;font-family:system-ui,"Apple SD Gothic Neo",sans-serif;padding:2em;line-height:1.8}
code{background:#000;padding:.15em .5em;border-radius:.3em;color:#2fbf71;user-select:all}
table{border-collapse:collapse;margin-top:1em}td,th{border:1px solid #2a3441;padding:.4em .9em;text-align:left}</style>
<h2>서버가 켜져 있습니다</h2>
<p>대시보드는 <code>/</code> 로 들어가면 됩니다.</p>
<table><tr><th>방</th><th>쌓인 기록</th><th>붙은 기기</th></tr>
${rs.map(x => `<tr><td>${x.방}</td><td>${x.기록}</td><td>${x.붙은기기}</td></tr>`).join("") || "<tr><td colspan=3>아직 없음</td></tr>"}</table>
<p style="color:#6b7887;margin-top:2em">기록은 <code>sessions/</code> 폴더에 한 줄씩 쌓입니다. 서버를 껐다 켜도 이어집니다.</p>`;
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    return res.end(body);
  }

  if (p === "/favicon.ico") { res.writeHead(204); return res.end(); }

  /* 정적 파일 */
  let file = p === "/" ? PAGE : decodeURIComponent(p.slice(1));
  if (file.includes("..")) return json(res, 400, { error: "no" });
  const full = path.join(DIR, file);
  if (fs.existsSync(full) && fs.statSync(full).isFile()) {
    const b = fs.readFileSync(full);
    res.writeHead(200, { "content-type": MIME[path.extname(full).toLowerCase()] || "application/octet-stream",
      "content-length": b.length, "cache-control": "no-store", "access-control-allow-origin": "*" });
    return res.end(b);
  }
  res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
  res.end("없는 주소입니다: " + p);
}

/* ---------- 켜기 ---------- */
http.createServer((q, s) => handle(q, s).catch(e => json(s, 500, { error: String(e) })))
  .listen(PORT, "0.0.0.0", () => {
    console.log("주민의견 실시간 대시보드 — 서버 시작 · 포트 " + PORT);
    console.log("  대시보드 : /");
    console.log("  상태     : /health");
    lanIPs().forEach(i => console.log("  같은 망  : http://" + i + ":" + PORT));
  });
