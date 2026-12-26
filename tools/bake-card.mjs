import puppeteer from 'puppeteer-core';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';

const dir = process.argv[2];
const outDir = process.argv[3];
const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.pdf': 'application/pdf', '.webp': 'image/webp', '.ico': 'image/x-icon', '.woff2': 'font/woff2', '.woff': 'font/woff' };
const server = http.createServer(async (req, res) => {
  try {
    let p = normalize(join(dir, decodeURIComponent((req.url || '/').split('?')[0])));
    if (p.endsWith('/') || !extname(p)) p = join(p, 'index.html');
    const b = await readFile(p);
    res.writeHead(200, { 'content-type': MIME[extname(p)] || 'application/octet-stream' });
    res.end(b);
  } catch { res.writeHead(404); res.end(); }
});
await new Promise((r) => server.listen(8098, r));

const browser = await puppeteer.launch({
  executablePath: '/usr/bin/google-chrome',
  headless: 'new',
  args: ['--no-sandbox', '--hide-scrollbars', '--force-device-scale-factor=4'],
});
const page = await browser.newPage();
await page.setViewport({ width: 1200, height: 900, deviceScaleFactor: 4 });
await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
await page.goto('http://localhost:8098/', { waitUntil: 'networkidle0' });
await page.waitForSelector('.id-card-holder');
await page.evaluate(() => {
  document.documentElement.style.scrollBehavior = 'auto';
  const a = document.querySelector('#about');
  window.scrollTo(0, a.getBoundingClientRect().top + window.scrollY);
});
await new Promise((r) => setTimeout(r, 1500));
await page.addStyleTag({ content: '*,*::before,*::after{animation:none!important;transition:none!important}' });
const el = await page.$('.id-card-holder');
await el.screenshot({ path: `${outDir}/card-front.png` });
await page.evaluate(() => document.querySelector('.id-card-holder').classList.add('show-back'));
await new Promise((r) => setTimeout(r, 400));
await el.screenshot({ path: `${outDir}/card-back.png` });
console.log('baked');
await browser.close();
server.close();
