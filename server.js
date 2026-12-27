// CLS63 online server — nə paket, nə də "npm install" lazımdır. Başlatmaq: node server.js
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path'),zlib=require('zlib');
const PORT=process.env.PORT||3000,MAXP=8,TICK=80;
const rooms=new Map();let nid=1;
const PUB=path.join(__dirname,'public'),IDX=path.join(PUB,'index.html');
let gz=null;
function html(req,res){fs.stat(IDX,(e,st)=>{if(e){res.writeHead(200,{'content-type':'text/plain; charset=utf-8'});return res.end('CLS63 server isleyir. Oyun faylini public/index.html kimi qoy.')}
 const ae=String(req.headers['accept-encoding']||'');
 if(ae.includes('gzip')){if(gz&&gz.m===st.mtimeMs)return res.writeHead(200,{'content-type':'text/html; charset=utf-8','content-encoding':'gzip','content-length':gz.b.length}),res.end(gz.b);
  fs.readFile(IDX,(e2,b)=>{if(e2){res.writeHead(500);return res.end()}zlib.gzip(b,{level:6},(e3,z)=>{gz={m:st.mtimeMs,b:z};res.writeHead(200,{'content-type':'text/html; charset=utf-8','content-encoding':'gzip','content-length':z.length});res.end(z)})})}
 else{res.writeHead(200,{'content-type':'text/html; charset=utf-8','content-length':st.size});fs.createReadStream(IDX).pipe(res)}})}
const srv=http.createServer((req,res)=>{if(req.url==='/health'){res.writeHead(200);return res.end('ok')}html(req,res)});
// ---- minimal WebSocket ----
function accept(req,sock){const k=req.headers['sec-websocket-key'];if(!k){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(k+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 sock.setNoDelay(true);const ws={sock:sock,buf:Buffer.alloc(0),open:true,room:null,id:'u'+(nid++),last:Date.now()};
 ws.send=o=>{if(!ws.open)return;const p=Buffer.from(JSON.stringify(o)),n=p.length;let h;if(n<126)h=Buffer.from([0x81,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=0x81;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=0x81;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}try{sock.write(Buffer.concat([h,p]))}catch(e){}};
 sock.on('data',d=>{ws.buf=Buffer.concat([ws.buf,d]);if(ws.buf.length>16384){close(ws);return}frames(ws)});
 sock.on('close',()=>close(ws));sock.on('error',()=>close(ws));}
function frames(ws){for(;;){const b=ws.buf;if(b.length<2)return;const op=b[0]&15,mask=b[1]&128;let n=b[1]&127,o=2;if(n===126){if(b.length<4)return;n=b.readUInt16BE(2);o=4}else if(n===127){if(b.length<10)return;n=Number(b.readBigUInt64BE(2));o=10}
 if(n>8192){close(ws);return}if(b.length<o+(mask?4:0)+n)return;let p=b.slice(o+(mask?4:0),o+(mask?4:0)+n);if(mask){const m=b.slice(o,o+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3]}
 ws.buf=b.slice(o+(mask?4:0)+n);
 if(op===8){close(ws);return}if(op===9){try{const h=Buffer.from([0x8a,p.length]);ws.sock.write(Buffer.concat([h,p]))}catch(e){}continue}if(op===1){let d;try{d=JSON.parse(p.toString())}catch(e){continue}if(d&&typeof d==='object')msg(ws,d)}}}
function close(ws){if(!ws.open)return;ws.open=false;try{ws.sock.destroy()}catch(e){}leave(ws)}
function leave(ws){const r=ws.room;if(!r)return;r.m.delete(ws.id);ws.room=null;if(!r.m.size)rooms.delete(r.code)}
const num=(v,a,b)=>typeof v==='number'&&isFinite(v)?Math.max(a,Math.min(b,v)):0;
const str=(v,n)=>String(v==null?'':v).slice(0,n);
function msg(ws,d){ws.last=Date.now();
 if(d.t==='create'){leave(ws);const code=str(d.code,6).toUpperCase().replace(/[^0-9A-Z]/g,'');if(code.length<4)return ws.send({t:'err',r:'Kod səhvdir'});if(rooms.has(code))return ws.send({t:'err',r:'taken'});
  const r={code:code,host:ws.id,name:str(d.name,22),pw:str(d.pw,16),map:d.map==='arena'?'arena':'hwy',traf:d.traf!==false,m:new Map()};rooms.set(code,r);join(ws,r,d);ws.send({t:'created',code:code,id:ws.id})}
 else if(d.t==='cfg'){const r=ws.room;if(!r||r.host!==ws.id)return;r.name=str(d.name,22);r.pw=str(d.pw,16);r.map=d.map==='arena'?'arena':'hwy';r.traf=d.traf!==false}
 else if(d.t==='join'){leave(ws);const code=str(d.code,6).toUpperCase(),r=rooms.get(code);if(!r)return ws.send({t:'err',r:'Belə otaq tapılmadı'});if(r.pw&&r.pw!==str(d.pw,16))return ws.send({t:'err',r:'Şifrə səhvdir'});if(r.m.size>=MAXP)return ws.send({t:'err',r:'Otaq doludur'});join(ws,r,d);ws.send({t:'ok',id:ws.id,room:{name:r.name,map:r.map,traf:r.traf}})}
 else if(d.t==='s'&&ws.room){const p=ws.room.m.get(ws.id);if(!p)return;p.car=str(d.car,8);p.x=num(d.x,-1e6,1e6);p.z=num(d.z,-1e6,1e6);p.h=num(d.h,-10,10);p.vx=num(d.vx,-300,300);p.vz=num(d.vz,-300,300);p.a=d.a?1:0;p.t=Date.now()}}
function join(ws,r,d){ws.room=r;r.m.set(ws.id,{ws:ws,n:str(d.n,14)||'Oyunçu',car:str(d.car,8)||'cls',x:0,z:0,h:0,vx:0,vz:0,a:0,t:Date.now()})}
setInterval(()=>{const now=Date.now();for(const r of rooms.values()){const list=[];for(const [id,p] of r.m){if(now-p.ws.last>20000){close(p.ws);continue}if(now-p.t<6000)list.push([id,p.n,p.car,p.x,p.z,p.h,p.vx,p.vz,p.a])}
 const o={t:'S',p:list};for(const p of r.m.values())p.ws.send(o)}},TICK);
srv.on('upgrade',(req,sock)=>accept(req,sock));
srv.listen(PORT,()=>console.log('CLS63 server hazırdır: http://localhost:'+PORT));
