// لوحة الترتيب المشتركة للعبة «أبطال الاتصال التسويقي».
// التخزين: Upstash Redis عبر REST (يضيفه Vercel من تبويب Storage). بلا تخزين تعمل اللعبة والترتيب محلي فقط.
const crypto = require("crypto");

const URL_ = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "").replace(/\/$/, "");
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const ADMIN = process.env.ADMIN_KEY || "";
const K = "abtal:";
const STAGES = 16, MAX_STAGE = 5200, MAX_ROWS = 3000, PER_MINUTE = 240;

const sha = s => crypto.createHash("sha256").update(String(s)).digest();
const isAdmin = k => !!ADMIN && typeof k === "string" && crypto.timingSafeEqual(sha(k), sha(ADMIN));
const clean = s => String(s == null ? "" : s)
  .replace(/[\u0000-\u001f\u007f​-‏‪-‮⁦-⁩]/g, "")
  .replace(/\s+/g, " ").trim().slice(0, 30);

async function redis(cmds) {
  const r = await fetch(URL_ + "/pipeline", {
    method: "POST",
    headers: { authorization: "Bearer " + TOKEN, "content-type": "application/json" },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error("store_" + r.status);
  return (await r.json()).map(x => { if (x.error) throw new Error("store_error"); return x.result; });
}

function board(flat) {
  const out = [], now = Date.now();
  for (let i = 0; flat && i + 1 < flat.length; i += 2) {
    try {
      const v = JSON.parse(flat[i + 1]);
      out.push({ k: flat[i], n: v.n, s: v.s, d: v.d, live: v.d < STAGES && now - v.t < 120000 });
    } catch (e) {}
  }
  out.sort((a, b) => b.s - a.s || b.d - a.d);
  return out.slice(0, 1000);
}

module.exports = async (req, res) => {
  const send = (status, obj, cache) => {
    res.statusCode = status;
    res.setHeader("content-type", "application/json; charset=utf-8");
    res.setHeader("cache-control", cache || "no-store");
    res.end(JSON.stringify(obj));
  };
  // no REST credentials: say so, and say when a Redis of another kind is connected instead
  if (!URL_ || !TOKEN) return send(200, { ok: false, reason: "no_store", hint: process.env.REDIS_URL || process.env.KV_URL ? "redis_url" : "" });
  try {
    if (req.method === "GET") {
      const [flat, ep] = await redis([["HGETALL", K + "scores"], ["GET", K + "epoch"]]);
      return send(200, { ok: true, e: +ep || 0, rows: board(flat) }, "public, s-maxage=3, stale-while-revalidate=10");
    }
    if (req.method !== "POST") return send(405, { ok: false, reason: "method" });
    let b = req.body;
    if (typeof b === "string") { try { b = JSON.parse(b); } catch (e) { b = null; } }
    if (!b || typeof b !== "object") return send(400, { ok: false, reason: "bad_request" });

    // أدوات المعلم: تحتاج ADMIN_KEY
    if (b.op) {
      if (!isAdmin(b.admin)) return send(403, { ok: false, reason: "forbidden" });
      if (b.op === "reset") {
        await redis([["DEL", K + "scores"], ["DEL", K + "removed"], ["SET", K + "epoch", String(Date.now())]]);
      } else if (b.op === "del") {
        if (!/^[a-f0-9]{16}$/.test(String(b.k || ""))) return send(400, { ok: false, reason: "bad_request" });
        await redis([["HDEL", K + "scores", b.k], ["SADD", K + "removed", b.k]]);
      } else if (b.op !== "check") return send(400, { ok: false, reason: "bad_request" });
      const [flat, ep] = await redis([["HGETALL", K + "scores"], ["GET", K + "epoch"]]);
      return send(200, { ok: true, e: +ep || 0, rows: board(flat) });
    }

    // حفظ نتيجة متسابق
    const id = String(b.id || ""), name = clean(b.name), score = Math.round(+b.score), done = Math.round(+b.done);
    if (!/^[A-Za-z0-9_-]{16,64}$/.test(id) || name.length < 2 || !(done >= 0 && done <= STAGES) || !(score >= 0 && score <= done * MAX_STAGE))
      return send(400, { ok: false, reason: "bad_request" });
    const k = sha(id).toString("hex").slice(0, 16);
    const ip = String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() || "x";
    const rl = K + "rl:" + sha(ip).toString("hex").slice(0, 16);
    const [ep, cur, removed, len, hits] = await redis([
      ["GET", K + "epoch"], ["HEXISTS", K + "scores", k], ["SISMEMBER", K + "removed", k], ["HLEN", K + "scores"],
      ["INCR", rl], ["EXPIRE", rl, 60],
    ]);
    const epoch = +ep || 0;
    if (hits > PER_MINUTE) return send(429, { ok: false, reason: "slow_down" });
    if (removed) return send(200, { ok: false, reason: "removed" });
    if (b.e != null && +b.e !== epoch) return send(200, { ok: false, reason: "reset", e: epoch });
    if (!cur && len >= MAX_ROWS) return send(200, { ok: false, reason: "full" });
    const [, flat] = await redis([
      ["HSET", K + "scores", k, JSON.stringify({ n: name, s: score, d: done, t: Date.now() })],
      ["HGETALL", K + "scores"],
    ]);
    return send(200, { ok: true, k, e: epoch, rows: board(flat) });
  } catch (e) {
    return send(503, { ok: false, reason: "unavailable" });
  }
};
