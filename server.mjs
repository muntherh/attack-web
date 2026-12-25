// node server.mjs        rooms for playing Bellhaven with friends.  Nothing to install: the WebSocket part is written out below (RFC 6455, text only)
// PORT the port (Railway, Render and others set it themselves)   ORIGINS allowed pages beside the server's own, comma separated (empty: any)   SITE a folder to hand out as well, for one address for everything (also: node server.mjs FOLDER ORIGINS)
// The server knows no accounts and keeps nothing: a room lives as long as somebody is in it.  It passes messages on; the first player of a room moves the giants.
import http from 'node:http';import fs from 'node:fs';import path from 'node:path';import {createHash,randomInt} from 'node:crypto';
const PORT=+(process.env.PORT||5300),ORIGINS=(process.env.ORIGINS||process.argv[3]||'').split(',').map(s=>s.trim()).filter(Boolean),SITE=process.env.SITE||process.argv[2]?path.resolve(process.env.SITE||process.argv[2]):null;
const MAX={rooms:300,people:8,bytes:16384,rate:70,quiet:45e3,sockets:1500},rooms=new Map(),LETTERS='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';let open=0;
const TYPE={html:'text/html; charset=utf-8',js:'text/javascript',bin:'application/octet-stream',jpg:'image/jpeg',png:'image/png',m4a:'audio/mp4',mp4:'video/mp4',txt:'text/plain; charset=utf-8',svg:'image/svg+xml',webp:'image/webp',ico:'image/x-icon'};
const web=http.createServer((q,r)=>{let u;try{u=decodeURIComponent(q.url.split('?')[0]);if(u.includes('\0'))throw 0}catch{r.writeHead(400);r.end();return}if(u==='/health'){r.writeHead(200,{'content-type':'application/json'});r.end(JSON.stringify({ok:true,rooms:rooms.size,people:open}));return}
  if(!SITE||q.method!=='GET'){r.writeHead(SITE?405:200,{'content-type':'text/plain'});r.end('Bellhaven rooms');return}
  const f=path.normalize(path.join(SITE,u==='/'?'index.html':u));if(!f.startsWith(SITE+path.sep)||/[\\/]\./.test(f.slice(SITE.length))){r.writeHead(404);r.end();return}
  fs.stat(f,(e,s)=>{if(e||!s.isFile()){r.writeHead(404);r.end();return}const H={'content-type':TYPE[f.split('.').pop()]||'application/octet-stream','cache-control':u==='/'?'no-cache':'max-age=3600','accept-ranges':'bytes'},g=/^bytes=(\d+)-(\d*)$/.exec(q.headers.range||''),a=g?+g[1]:0,b=g&&g[2]?Math.min(+g[2],s.size-1):s.size-1,part=g&&a<=b;   // films are asked for in parts
    r.writeHead(part?206:200,{...H,'content-length':part?b-a+1:s.size,...(part?{'content-range':`bytes ${a}-${b}/${s.size}`}:{})});fs.createReadStream(f,part?{start:a,end:b}:{}).on('error',()=>r.destroy()).pipe(r)})});
// ---------------------------------------------------------------- the line to one player
class Line{
  constructor(s){this.s=s;this.buf=Buffer.alloc(0);this.parts=[];this.size=0;this.seen=Date.now();this.t0=Date.now();this.n=0;this.room=null;this.dead=false;open++;s.setNoDelay(true);s.on('data',d=>{try{this.eat(d)}catch{this.close()}});s.on('close',()=>this.gone());s.on('error',()=>this.gone())}
  frame(op,b){const n=b.length,h=n<126?Buffer.from([0x80|op,n]):n<65536?Buffer.from([0x80|op,126,n>>8,n&255]):null;if(!h||this.dead)return;if(this.s.writableLength>1<<20){this.close();return}this.s.write(Buffer.concat([h,b]))}
  send(o){this.frame(1,Buffer.from(typeof o==='string'?o:JSON.stringify(o)))}
  close(){if(!this.dead){this.frame(8,Buffer.alloc(0));this.s.destroy();this.gone()}}
  gone(){if(this.dead)return;this.dead=true;open--;leave(this)}
  eat(d){this.buf=this.buf.length?Buffer.concat([this.buf,d]):d;this.seen=Date.now();
    for(;;){const b=this.buf;if(b.length<2)return;const fin=b[0]&128,op=b[0]&15;let n=b[1]&127,i=2;if(!(b[1]&128)||b[0]&112)return this.close();if(n===126){if(b.length<4)return;n=b.readUInt16BE(2);i=4}else if(n===127)return this.close();if(n+this.size>MAX.bytes)return this.close();if(b.length<i+4+n)return;
      const k=b.subarray(i,i+4),p=Buffer.from(b.subarray(i+4,i+4+n));for(let j=0;j<n;j++)p[j]^=k[j&3];this.buf=b.subarray(i+4+n);
      if(op===8)return this.close();if(op===9){this.frame(10,p);continue}if(op===10)continue;if(op!==1&&op!==0)return this.close();this.parts.push(p);this.size+=n;if(!fin)continue;const m=Buffer.concat(this.parts).toString('utf8');this.parts=[];this.size=0;
      const now=Date.now();if(now-this.t0>1000){this.t0=now;this.n=0}if(++this.n>MAX.rate){if(this.n>MAX.rate*4)return this.close();continue}hear(this,m)}}
}
web.on('upgrade',(q,s)=>{const key=q.headers['sec-websocket-key'],o=q.headers.origin||'';if(!key||(q.headers.upgrade||'').toLowerCase()!=='websocket'||open>=MAX.sockets||(ORIGINS.length&&!ORIGINS.includes(o)&&o.replace(/^https?:\/\//,'')!==q.headers.host)){s.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');return}
  s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');new Line(s)});
// ---------------------------------------------------------------- rooms
const word=s=>String(s??'').replace(/[\p{C}<>&"'`]/gu,'').trim().slice(0,16)||'?',who=n=>Math.max(0,Math.min(10,n|0));
const others=(l,m)=>{const s=typeof m==='string'?m:JSON.stringify(m);for(const p of l.room.people)if(p!==l)p.send(s)};
function enter(l,r,m){leave(l);l.id=++r.last;l.name=word(m.name);for(let n=2,b=l.name.slice(0,13);r.people.some(p=>p.name===l.name);n++)l.name=b+' '+n;l.who=who(m.who);l.room=r;r.people.push(l);l.send({t:'room',code:r.code,mode:r.mode,you:l.id,host:r.people[0].id,people:r.people.map(p=>({id:p.id,name:p.name,who:p.who}))});others(l,{t:'in',id:l.id,name:l.name,who:l.who})}
function leave(l){const r=l.room;if(!r)return;const first=r.people[0]===l;others(l,{t:'out',id:l.id});r.people.splice(r.people.indexOf(l),1);l.room=null;if(!r.people.length)rooms.delete(r.code);else if(first)for(const p of r.people)p.send({t:'host',id:r.people[0].id})}
function hear(l,s){let m;try{m=JSON.parse(s)}catch{return}if(!m||typeof m!=='object')return;
  if(m.t==='new'){if(rooms.size>=MAX.rooms)return l.send({t:'no',why:'busy'});let c;do{c=Array.from({length:4},()=>LETTERS[randomInt(LETTERS.length)]).join('')}while(rooms.has(c));const r={code:c,mode:m.mode==='foe'?'foe':'ally',people:[],last:0};rooms.set(c,r);enter(l,r,m)}
  else if(m.t==='join'){const r=rooms.get(String(m.code??'').toUpperCase().trim());if(!r)return l.send({t:'no',why:'code'});if(r===l.room)return;if(r.people.length>=MAX.people)return l.send({t:'no',why:'full'});enter(l,r,m)}
  else if(m.t==='bye')leave(l);else if(m.t==='away'){const r=l.room;   // the leading player looks at another window, where a browser stops the pictures: somebody else moves the giants
    if(r&&r.people[0]===l&&r.people.length>1){r.people.push(r.people.shift());for(const p of r.people)p.send({t:'host',id:r.people[0].id})}}else if(m.t==='ping')l.send({t:'pong',a:+m.a||0});
  else if(l.room&&(m.t==='s'||m.t==='g'||m.t==='e')){   // s my own body, g the giants (only from the first player), e something that happened, to everybody or to one
    if(m.t==='g'&&l.room.people[0]!==l)return;m.i=l.id;const o=JSON.stringify(m);if(m.t==='e'&&m.to){const p=l.room.people.find(p=>p.id===m.to);p?.send(o);return}others(l,o)}}
const tidy=setInterval(()=>{const now=Date.now();for(const r of [...rooms.values()])for(const p of [...r.people]){if(now-p.seen>MAX.quiet)p.close();else p.frame(9,Buffer.alloc(0))}},15e3);
web.listen(PORT,()=>console.log('rooms on port '+web.address().port));
for(const s of ['SIGTERM','SIGINT'])process.on(s,()=>{clearInterval(tidy);for(const r of [...rooms.values()])for(const p of [...r.people])p.close();web.close(()=>process.exit(0));setTimeout(()=>process.exit(0),1500).unref()});
