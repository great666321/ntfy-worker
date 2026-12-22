// ntfy-compatible server for Cloudflare Pages Functions + D1 (binding: DB)
const enc=new TextEncoder();
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const rid=()=>[...crypto.getRandomValues(new Uint8Array(8))].map(b=>'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'[b%62]).join('');
async function init(db){await db.prepare('CREATE TABLE IF NOT EXISTS msgs(id TEXT PRIMARY KEY,topic TEXT,ts INTEGER,data TEXT)').run();await db.prepare('CREATE INDEX IF NOT EXISTS idx_msgs ON msgs(topic,ts)').run();}
async function sinceTs(db,topics,since){if(!since||since==='none')return Date.now();if(since==='all')return 0;if(since==='latest'){const r=await db.prepare(`SELECT MAX(ts) m FROM msgs WHERE topic IN (${topics.map(()=>'?').join(',')})`).bind(...topics).first();return r&&r.m?r.m:Date.now();}const d=since.match(/^(\d+)(s|m|h|d)$/);if(d)return Date.now()-d[1]*{s:1e3,m:6e4,h:36e5,d:864e5}[d[2]];if(/^\d+$/.test(since))return +since*1000;const r=await db.prepare('SELECT ts FROM msgs WHERE id=?').bind(since).first();return r?r.ts:Date.now();}
async function fetchMsgs(db,topics,after){const r=await db.prepare(`SELECT data,ts FROM msgs WHERE topic IN (${topics.map(()=>'?').join(',')}) AND ts>? ORDER BY ts ASC LIMIT 100`).bind(...topics,after).all();return r.results||[];}
function json(o,s=200){return new Response(JSON.stringify(o),{status:s,headers:{'content-type':'application/json','access-control-allow-origin':'*'}});}
export async function onRequest(ctx){
 const {request:req,env}=ctx;const url=new URL(req.url);const parts=url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
if(parts[0]&&parts[0].includes('.'))return ctx.next();
 if(req.method==='OPTIONS')return new Response(null,{headers:{'access-control-allow-origin':'*','access-control-allow-methods':'GET,POST,PUT,OPTIONS','access-control-allow-headers':'*'}});
 if(parts.length===0&&req.method==='GET')return new Response('ntfy-compatible server (Cloudflare Pages + D1)\n',{headers:{'content-type':'text/plain'}});
 if((parts.join('/')==='v1/health'||parts[0]==='healthz')&&req.method==='GET')return json({healthy:true});
 if(!env.DB)return json({code:50001,http:500,error:'D1 binding DB missing'},500);
 const db=env.DB;await init(db);
 if(parts.length===0&&(req.method==='POST'||req.method==='PUT')){let b={};try{b=await req.json();}catch(e){}if(!b.topic)return json({code:40001,http:400,error:'topic missing'},400);return publish(db,b.topic,b.message||'',b);}
 const topics=parts[0].split(',');
 if(topics.some(t=>!/^[-_A-Za-z0-9]{1,64}$/.test(t)))return json({code:40001,http:400,error:'invalid topic'},400);
 if((req.method==='POST'||req.method==='PUT')&&parts.length===1){const body=await req.text();const h=req.headers;return publish(db,topics[0],body,{title:h.get('title')||h.get('x-title'),priority:+(h.get('priority')||h.get('x-priority')||3),tags:(h.get('tags')||h.get('x-tags')||'').split(',').filter(Boolean),click:h.get('click')||h.get('x-click')});}
 if(parts[1]==='ws'){
  if(req.headers.get('Upgrade')!=='websocket')return json({code:40001,http:400,error:'websocket upgrade required'},400);
  const pair=new WebSocketPair();const client=pair[0],server=pair[1];server.accept();
  let after=await sinceTs(db,topics,url.searchParams.get('since'));let alive=true;
  server.addEventListener('close',()=>alive=false);server.addEventListener('error',()=>alive=false);
  server.addEventListener('message',e=>{try{const m=JSON.parse(e.data);if(m.event==='ping')server.send(JSON.stringify({id:rid(),time:Math.floor(Date.now()/1000),event:'keepalive',topic:topics[0]}));}catch(x){}});
  ctx.waitUntil((async()=>{try{server.send(JSON.stringify({id:rid(),time:Math.floor(Date.now()/1000),event:'open',topic:topics[0]}));let lastPing=Date.now();while(alive){const rows=await fetchMsgs(db,topics,after);for(const r of rows){server.send(r.data);after=Math.max(after,r.ts);}if(Date.now()-lastPing>25000){server.send(JSON.stringify({id:rid(),time:Math.floor(Date.now()/1000),event:'keepalive',topic:topics[0]}));lastPing=Date.now();}await sleep(2000);}}catch(e){try{server.close();}catch(x){}}})());
  return new Response(null,{status:101,webSocket:client});
 }
 if(req.method==='GET'&&(parts[1]==='json'||parts[1]==='sse'||parts.length===1)){
  const sse=parts[1]==='sse'||parts.length===1;let after=await sinceTs(db,topics,url.searchParams.get('since'));
  const fmt=m=>sse?`data: ${m}\n\n`:m+'\n';
  if(url.searchParams.get('poll')==='1'){const rows=await fetchMsgs(db,topics,after);return new Response(rows.map(r=>fmt(r.data)).join(''),{headers:{'content-type':sse?'text/event-stream':'application/x-ndjson','access-control-allow-origin':'*'}});}
  let closed=false;const stream=new ReadableStream({async start(c){const send=o=>{try{c.enqueue(enc.encode(fmt(typeof o==='string'?o:JSON.stringify(o))));}catch(e){closed=true;}};send({id:rid(),time:Math.floor(Date.now()/1000),event:'open',topic:topics[0]});let lastPing=Date.now();while(!closed){try{const rows=await fetchMsgs(db,topics,after);for(const r of rows){send(r.data);after=Math.max(after,r.ts);}if(Date.now()-lastPing>25000){send({id:rid(),time:Math.floor(Date.now()/1000),event:'keepalive',topic:topics[0]});lastPing=Date.now();}}catch(e){await sleep(5000);}await sleep(2000);}},cancel(){closed=true;}});
  return new Response(stream,{headers:{'content-type':sse?'text/event-stream':'application/x-ndjson','cache-control':'no-cache','access-control-allow-origin':'*','x-accel-buffering':'no'}});
 }
 return json({code:40401,http:404,error:'not found'},404);
}
async function publish(db,topic,message,o={}){const now=Date.now();const msg={id:rid(),time:Math.floor(now/1000),expires:Math.floor(now/1000)+43200,event:'message',topic,message:String(message||'')};if(o.title)msg.title=o.title;if(o.priority)msg.priority=o.priority;if(o.tags&&o.tags.length)msg.tags=o.tags;if(o.click)msg.click=o.click;await db.prepare('INSERT INTO msgs(id,topic,ts,data) VALUES(?,?,?,?)').bind(msg.id,topic,now,JSON.stringify(msg)).run();await db.prepare('DELETE FROM msgs WHERE ts<?').bind(now-7*864e5).run();return json(msg);}
