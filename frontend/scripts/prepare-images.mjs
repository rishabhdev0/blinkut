import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

const ROOT = path.resolve(import.meta.dirname, "..");
const BRAIN_DIR =
  "C:\\Users\\ASUS\\.gemini\\antigravity\\brain\\947e57d1-3c98-4e61-b6b1-4d715e0fdfe7";

const SOURCES = {
  sheet: path.join(BRAIN_DIR, "blinkut_3x3_products_grid_1798046543895.jpg"),
  sheet2: path.join(BRAIN_DIR, "blinkut_extra_3x3_products_grid_1798050720797.jpg"),
  banner: path.join(BRAIN_DIR, ".user_uploaded", "media_1798038599997_c6b7d75e.jpg"),
  heroBag: path.join(BRAIN_DIR, "festival_bag_diya_hero_1798050719391.jpg"),
  grocery: path.join(BRAIN_DIR, "grocery_essentials_packshot_1798046544635.jpg"),
  sweets: path.join(BRAIN_DIR, "festive_mithai_packshot_white_1798046571196.jpg"),
  opsWarehouse: path.join(BRAIN_DIR, "ops_warehouse_hero_1798052303742.jpg"),
  opsLaptop: path.join(BRAIN_DIR, "ops_signin_laptop_1798052309863.jpg"),
  opsServer: path.join(BRAIN_DIR, "ops_server_restock_1798052305435.jpg"),
};

const JOBS = [
  // Contact sheet 1 (512x512 WebP)
  { key: "sheet", row: 0, col: 0, size: 512, out: "public/images/products/alphonso-mango.webp" },
  { key: "sheet", row: 0, col: 1, size: 512, out: "public/images/products/mysore-pak.webp" },
  { key: "sheet", row: 0, col: 2, size: 512, out: "public/images/products/almonds.webp" },
  { key: "sheet", row: 1, col: 0, size: 512, out: "public/images/products/cashews.webp" },
  { key: "sheet", row: 1, col: 1, size: 512, out: "public/images/products/cookies.webp" },
  { key: "sheet", row: 1, col: 2, size: 512, out: "public/images/products/strawberries.webp" },
  { key: "sheet", row: 2, col: 0, size: 512, out: "public/images/products/milk.webp" },
  { key: "sheet", row: 2, col: 1, size: 512, out: "public/images/products/pistachios.webp" },
  { key: "sheet", row: 2, col: 2, size: 512, out: "public/images/products/sweets-box.webp" },

  // Contact sheet 2 (512x512 WebP)
  { key: "sheet2", row: 0, col: 0, size: 512, out: "public/images/products/filter-coffee.webp" },
  { key: "sheet2", row: 0, col: 1, size: 512, out: "public/images/products/diya-set.webp" },
  { key: "sheet2", row: 0, col: 2, size: 512, out: "public/images/products/cow-ghee.webp" },
  { key: "sheet2", row: 1, col: 0, size: 512, out: "public/images/products/namkeen-bowl.webp" },
  { key: "sheet2", row: 1, col: 1, size: 512, out: "public/images/products/sourdough-bread.webp" },
  { key: "sheet2", row: 1, col: 2, size: 512, out: "public/images/products/brown-eggs.webp" },
  { key: "sheet2", row: 2, col: 0, size: 512, out: "public/images/products/baby-spinach.webp" },
  { key: "sheet2", row: 2, col: 1, size: 512, out: "public/images/products/vine-tomatoes.webp" },
  { key: "sheet2", row: 2, col: 2, size: 512, out: "public/images/products/cold-oil-bottle.webp" },

  // Storefront banners & fallbacks
  { key: "banner", row: -1, col: -1, size: 900, preserveAspect: false, out: "public/images/banners/festival-drop.webp" },
  { key: "heroBag", row: -1, col: -1, size: 960, preserveAspect: true, out: "public/images/banners/festival-bag-hero.webp" },
  { key: "grocery", row: -1, col: -1, size: 512, preserveAspect: false, out: "public/images/fallbacks/grocery.webp" },
  { key: "sweets", row: -1, col: -1, size: 512, preserveAspect: false, out: "public/images/fallbacks/sweets.webp" },

  // Ops Desk illustrations
  { key: "opsWarehouse", row: -1, col: -1, size: 1120, preserveAspect: true, out: "public/images/ops/warehouse-hero.webp" },
  { key: "opsLaptop", row: -1, col: -1, size: 760, preserveAspect: true, out: "public/images/ops/signin-laptop.webp" },
  { key: "opsServer", row: -1, col: -1, size: 512, preserveAspect: false, out: "public/images/ops/server-restock.webp" },
];

function findBrowser() {
  const localChrome = process.env.LOCALAPPDATA
    ? path.join(process.env.LOCALAPPDATA, "Google", "Chrome", "Application", "chrome.exe")
    : "";
  const candidates = [
    "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
    "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe",
    localChrome,
    "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
    "C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe",
  ].filter(Boolean);
  return candidates.find((p) => fs.existsSync(p));
}

for (const [k, filePath] of Object.entries(SOURCES)) {
  if (!fs.existsSync(filePath)) {
    console.error(`Missing source image (${k}): ${filePath}`);
    process.exit(1);
  }
}

for (const job of JOBS) {
  fs.mkdirSync(path.dirname(path.join(ROOT, job.out)), { recursive: true });
}

const browserPath = findBrowser();
if (!browserPath) {
  console.error("Could not locate Chrome or Edge to encode WebP images.");
  process.exit(1);
}

let savedCount = 0;
let doneResolve;
const allDone = new Promise((res) => {
  doneResolve = res;
});

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || "/", "http://127.0.0.1");
  if (req.method === "GET" && url.pathname.startsWith("/src/")) {
    const key = url.pathname.slice(5);
    const fp = SOURCES[key];
    if (!fp) {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(200, { "Content-Type": "image/jpeg" });
    fs.createReadStream(fp).pipe(res);
    return;
  }

  if (req.method === "POST" && url.pathname === "/save") {
    const idx = Number(url.searchParams.get("i"));
    const job = JOBS[idx];
    if (!job) {
      res.writeHead(400).end();
      return;
    }
    const chunks = [];
    for await (const ch of req) chunks.push(ch);
    const buf = Buffer.concat(chunks);
    const target = path.join(ROOT, job.out);
    fs.writeFileSync(target, buf);
    savedCount++;
    console.log(`Wrote ${job.out} (${buf.length} bytes)`);
    res.writeHead(200).end("ok");
    if (savedCount === JOBS.length) {
      doneResolve();
    }
    return;
  }

  if (req.method !== "GET" || url.pathname !== "/") {
    res.writeHead(404).end();
    return;
  }

  res.writeHead(200, { "Content-Type": "text/html" });
  res.end(`<!doctype html><html><body><script>
const jobs = ${JSON.stringify(JOBS)};
async function loadImg(key) {
  const img = new Image();
  img.src = "/src/" + key;
  await img.decode();
  return img;
}
(async () => {
  const cache = {};
  for (let i = 0; i < jobs.length; i++) {
    const j = jobs[i];
    if (!cache[j.key]) cache[j.key] = await loadImg(j.key);
    const img = cache[j.key];
    const canvas = document.createElement("canvas");
    if (j.preserveAspect) {
      const scale = Math.min(1, j.size / Math.max(img.naturalWidth, img.naturalHeight));
      canvas.width = Math.round(img.naturalWidth * scale);
      canvas.height = Math.round(img.naturalHeight * scale);
      const ctx = canvas.getContext("2d");
      ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
    } else {
      canvas.width = j.size;
      canvas.height = j.size;
      const ctx = canvas.getContext("2d");
      ctx.fillStyle = "#ffffff";
      ctx.fillRect(0, 0, j.size, j.size);
      if (j.row >= 0) {
        const cw = img.naturalWidth / 3;
        const ch = img.naturalHeight / 3;
        const scale = Math.min(j.size / cw, j.size / ch);
        const dw = cw * scale;
        const dh = ch * scale;
        const dx = (j.size - dw) / 2;
        const dy = (j.size - dh) / 2;
        ctx.drawImage(img, j.col * cw, j.row * ch, cw, ch, dx, dy, dw, dh);
      } else {
        const scale = Math.min(j.size / img.naturalWidth, j.size / img.naturalHeight);
        const dw = img.naturalWidth * scale;
        const dh = img.naturalHeight * scale;
        const dx = (j.size - dw) / 2;
        const dy = (j.size - dh) / 2;
        ctx.drawImage(img, 0, 0, img.naturalWidth, img.naturalHeight, dx, dy, dw, dh);
      }
    }
    const blob = await new Promise((r) => canvas.toBlob(r, "image/webp", 0.92));
    await fetch("/save?i=" + i, { method: "POST", body: blob });
  }
})();
</script></body></html>`);
});

await new Promise((r) => server.listen(0, "127.0.0.1", r));
const port = server.address().port;
const tempProfile = fs.mkdtempSync(path.join(os.tmpdir(), "blinkut-webp-"));

const chrome = spawn(
  browserPath,
  [
    "--headless=new",
    "--disable-gpu",
    "--no-sandbox",
    "--no-first-run",
    "--no-default-browser-check",
    `--user-data-dir=${tempProfile}`,
    `http://127.0.0.1:${port}/`,
  ],
  { stdio: "ignore" }
);

const cleanup = () => {
  try {
    chrome.kill();
  } catch {}
  try {
    server.closeAllConnections?.();
    server.close();
  } catch {}
  try {
    fs.rmSync(tempProfile, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  } catch {}
};

const timer = setTimeout(() => {
  console.error("Timed out encoding WebP assets.");
  cleanup();
  process.exit(1);
}, 30000);

try {
  await allDone;
} finally {
  clearTimeout(timer);
  cleanup();
}
console.log(`Prepared all ${JOBS.length} WebP assets in public/images/.`);
