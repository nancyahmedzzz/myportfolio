import puppeteer from 'puppeteer-core';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
const dir='/workspace/mp3/demo';
const MIME={'.html':'text/html','.js':'text/javascript','.png':'image/png','.jpg':'image/jpeg'};
const server=http.createServer(async(req,res)=>{try{let p=normalize(join(dir,decodeURIComponent((req.url||'/').split('?')[0])));if(p.endsWith('/')||!extname(p))p=join(p,'index.html');const b=await readFile(p);res.writeHead(200,{'content-type':MIME[extname(p)]||'application/octet-stream'});res.end(b);}catch{res.writeHead(404);res.end();}});
await new Promise(r=>server.listen(8099,r));
const browser=await puppeteer.launch({executablePath:'/usr/bin/google-chrome',headless:'new',args:['--no-sandbox','--use-gl=swiftshader','--enable-unsafe-swiftshader']});
const page=await browser.newPage();
await page.setViewport({width:420,height:700,deviceScaleFactor:1});
await page.goto('http://localhost:8099/',{waitUntil:'load',timeout:20000});
await new Promise(r=>setTimeout(r,1500));
// idle drift check over 3s with no input
const idle=await page.evaluate(async()=>{const s=[];const t0=performance.now();while(performance.now()-t0<3000){s.push(window.__card.getState());await new Promise(r=>requestAnimationFrame(r));}return s;});
const span=a=>Math.max(...a)-Math.min(...a);
const idleSpan={x:span(idle.map(s=>s.x)).toFixed(3),tilt:(span(idle.map(s=>s.tilt))*180/Math.PI).toFixed(2)};
const box=await page.evaluate(()=>{const r=document.getElementById('stage').getBoundingClientRect();return{x:r.x+r.width/2,y:r.y+r.height*0.62};});
await page.mouse.move(box.x,box.y);
await page.mouse.down();
for(let i=1;i<=20;i++){await page.mouse.move(box.x+i*7,box.y+i*1.5);await new Promise(r=>setTimeout(r,25));}
await page.mouse.up();
const trace=await page.evaluate(async()=>{const s=[];const t0=performance.now();while(performance.now()-t0<4000){s.push({t:(performance.now()-t0)/1000,...window.__card.getState()});await new Promise(r=>requestAnimationFrame(r));}return s;});
const rest=trace[trace.length-1];
let settle=null;
for(let i=trace.length-1;i>=0;i--){const d=Math.abs(trace[i].x-rest.x)+Math.abs(trace[i].tilt-rest.tilt);if(d>0.25){settle=trace[Math.min(i+1,trace.length-1)].t;break;}}
console.log(JSON.stringify({idleSpan, settleSeconds:settle, restX:+rest.x.toFixed(2), restTiltDeg:+(rest.tilt*180/Math.PI).toFixed(2), maxX:+Math.max(...trace.map(s=>Math.abs(s.x))).toFixed(2)},null,1));
await browser.close();server.close();
