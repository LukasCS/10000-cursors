// Runs the browser page's own script in Node (22 or newer has a built-in
// WebSocket) with a minimal stand-in for the DOM, against a running server.
// Checks that the page's JavaScript sends moves the server accepts and
// decodes the server's messages correctly.
//
//   node scripts/page_smoke.mjs 127.0.0.1:4000
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const host = process.argv[2] || "127.0.0.1:4000";
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const html = readFileSync(join(root, "priv/static/index.html"), "utf8");
const script = html.match(/<script>([\s\S]*)<\/script>/)[1];

function fail(msg) { console.error("FAIL:", msg); process.exit(1); }

// Minimal DOM stand-ins.
const elements = {};
const handlers = {};
const ctx = new Proxy({}, { get: (t, k) => (k in t ? t[k] : () => {}), set: (t, k, v) => ((t[k] = v), true) });
const canvas = {
  width: 0, height: 0,
  getContext: () => ctx,
  addEventListener: (name, fn) => { handlers[name] = fn; },
};
globalThis.window = { innerWidth: 1000, innerHeight: 500, devicePixelRatio: 1, addEventListener() {} };
globalThis.document = {
  getElementById: id => id === "c" ? canvas : (elements[id] ||= { textContent: "", className: "" }),
};
globalThis.location = { protocol: "http:", host };
globalThis.requestAnimationFrame = fn => setTimeout(fn, 16);

// Run the page.
new Function(script)();

// A second, plain client watches what the server broadcasts.
const seen = [];
let pageId = 0;
const watcher = new WebSocket(`ws://${host}/ws`);
watcher.binaryType = "arraybuffer";
watcher.onmessage = e => {
  const v = new DataView(e.data);
  if (v.getUint8(0) !== 2) return;
  const count = v.getUint32(5);
  for (let i = 0, o = 9; i < count; i++, o += 8) {
    seen.push([v.getUint32(o), v.getUint16(o + 4), v.getUint16(o + 6)]);
  }
};

await new Promise(r => setTimeout(r, 500));
const me = elements.me?.textContent || "";
const match = me.match(/#(\d+)/);
if (!match) fail(`page did not show its id (got "${me}")`);
pageId = Number(match[1]);
if (elements.status?.textContent !== "live") fail("page status is not live");

// Move the pointer to the middle of the 1000x500 canvas.
handlers.pointermove({ clientX: 500, clientY: 250 });
await new Promise(r => setTimeout(r, 400));

const mine = seen.filter(([id]) => id === pageId);
if (mine.length === 0) fail("the server never broadcast the page's move");
const [, x, y] = mine[mine.length - 1];
if (Math.abs(x - 32767) > 1 || Math.abs(y - 32767) > 1) fail(`wrong position ${x},${y}`);

const online = Number((elements.online?.textContent || "0").replace(/\D/g, ""));
if (online < 2) fail(`page shows ${online} online, expected at least 2`);

console.log(`page ok: id #${pageId}, move broadcast as ${x},${y}, page shows ${online} online`);
process.exit(0);
