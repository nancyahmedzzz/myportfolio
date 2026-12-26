import puppeteer from 'puppeteer-core';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { mkdir, rm } from 'node:fs/promises';

const dir = '/workspace/mp3/demo';
const framesDir = '/tmp/frames';
await rm(framesDir, { recursive: true, force: true });
await mkdir(framesDir, { recursive: true });

const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.jpg': 'image/jpeg' };
const server = http.createServer(async (req, res) => {
  try {
    let p = normalize(join(dir, decodeURIComponent((req.url || '/').split('?')[0])));
    if (p.endsWith('/') || !extname(p)) p = join(p, 'index.html');
    const b = await readFile(p);
    res.writeHead(200, { 'content-type': MIME[extname(p)] || 'application/octet-stream' });
    res.end(b);
  } catch { res.writeHead(404); res.end(); }
});
await new Promise((r) => server.listen(8099, r));

const browser = await puppeteer.launch({
  executablePath: '/usr/bin/google-chrome',
  headless: 'new',
  args: ['--no-sandbox', '--hide-scrollbars', '--use-gl=swiftshader', '--enable-unsafe-swiftshader'],
});
const page = await browser.newPage();
await page.setViewport({ width: 420, height: 700, deviceScaleFactor: 2 });
await page.goto('http://localhost:8099/', { waitUntil: 'load', timeout: 20000 });
await new Promise((r) => setTimeout(r, 1200));

const stage = await page.$('#stage');
const box = await stage.boundingBox();
const cx = box.x + box.width / 2;
const cy = box.y + box.height * 0.62;

// face still, before anything moves
await stage.screenshot({ path: '/downloads/card3d-face.png' });

let n = 0;
const shots = [];
const capturing = (async () => {
  const end = Date.now() + 7000;
  while (Date.now() < end) {
    const path = `${framesDir}/f_${String(n).padStart(4, '0')}.png`;
    await page.screenshot({ path, clip: { x: box.x - 10, y: box.y - 10, width: box.width + 20, height: box.height + 20 } });
    shots.push(path);
    n += 1;
  }
})();

// 1. drag to the right and down, then let go
await new Promise((r) => setTimeout(r, 600));
await page.mouse.move(cx, cy);
await page.mouse.down();
for (let i = 1; i <= 26; i += 1) {
  await page.mouse.move(cx + i * 6, cy + i * 1.2);
  await new Promise((r) => setTimeout(r, 30));
}
await page.mouse.up();

// 2. settle, then a click to turn it over
await new Promise((r) => setTimeout(r, 2200));
await page.mouse.move(cx, cy);
await page.mouse.down();
await page.mouse.up();
await new Promise((r) => setTimeout(r, 900));
const flips = await page.evaluate(() => window.__flips ?? 0);
await stage.screenshot({ path: '/downloads/card3d-back.png' });

await capturing;
await browser.close();
server.close();
console.log(JSON.stringify({ frames: shots.length, flips }, null, 1));
