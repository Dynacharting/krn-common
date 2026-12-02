// ENC-1888: record the feed's WebSocket frames verbatim, one frame per line,
// exactly as krn's WsFeedClient would receive them after sending
// IFeedAdapter::subscribeMessage({"*"}).
// Usage: node capture.mjs <url> <seconds> <out.ndjson>
import { createWriteStream } from "node:fs";

const [url, secs, outPath] = process.argv.slice(2);
const out = createWriteStream(outPath);
let n = 0, binary = 0;
const ws = new WebSocket(url);
ws.binaryType = "arraybuffer";
ws.onopen = () => {
  ws.send(JSON.stringify({ action: "subscribe", symbols: ["*"] }));
  setTimeout(() => { ws.close(); }, Number(secs) * 1000);
};
ws.onmessage = (ev) => {
  if (typeof ev.data !== "string") { binary++; return; }
  if (ev.data.includes("\n")) throw new Error("frame contains a newline");
  out.write(ev.data + "\n");
  n++;
};
ws.onclose = () => {
  out.end(() => {
    console.log(JSON.stringify({ frames: n, binaryFramesDropped: binary }));
    process.exit(binary ? 1 : 0);
  });
};
ws.onerror = (e) => { console.error("ws error", e.message ?? e); process.exit(2); };
