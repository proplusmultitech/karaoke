// tvbridge.js - ตัวกลางในบ้าน: รับคำสั่งจากหน้าขอเพลง (ห้องที่ตั้งไว้เท่านั้น) แล้วสั่งทีวี LG webOS ในวง LAN
// ใช้ Node 18+ ไม่ต้องลงอะไรเพิ่ม  วิธีใช้: node tvbridge.js --room <รหัสห้อง>
'use strict';
const net=require('net'),tls=require('tls'),dgram=require('dgram'),http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const CFG_FILE=path.join(__dirname,'tvbridge.json');
const MANIFEST={"appVersion": "1.1", "manifestVersion": 1, "permissions": ["LAUNCH", "LAUNCH_WEBAPP", "APP_TO_APP", "CLOSE", "TEST_OPEN", "TEST_PROTECTED", "CONTROL_AUDIO", "CONTROL_DISPLAY", "CONTROL_INPUT_JOYSTICK", "CONTROL_INPUT_MEDIA_RECORDING", "CONTROL_INPUT_MEDIA_PLAYBACK", "CONTROL_INPUT_TV", "CONTROL_POWER", "CONTROL_TV_SCREEN", "READ_APP_STATUS", "READ_CURRENT_CHANNEL", "READ_INPUT_DEVICE_LIST", "READ_NETWORK_STATE", "READ_RUNNING_APPS", "READ_TV_CHANNEL_LIST", "WRITE_NOTIFICATION_TOAST", "READ_POWER_STATE", "READ_COUNTRY_INFO", "CONTROL_INPUT_TEXT", "CONTROL_MOUSE_AND_KEYBOARD", "READ_INSTALLED_APPS", "READ_SETTINGS"], "signatures": [{"signature": "eyJhbGdvcml0aG0iOiJSU0EtU0hBMjU2Iiwia2V5SWQiOiJ0ZXN0LXNpZ25pbmctY2VydCIsInNpZ25hdHVyZVZlcnNpb24iOjF9.hrVRgjCwXVvE2OOSpDZ58hR+59aFNwYDyjQgKk3auukd7pcegmE2CzPCa0bJ0ZsRAcKkCTJrWo5iDzNhMBWRyaMOv5zWSrthlf7G128qvIlpMT0YNY+n/FaOHE73uLrS/g7swl3/qH/BGFG2Hu4RlL48eb3lLKqTt2xKHdCs6Cd4RMfJPYnzgvI4BNrFUKsjkcu+WD4OO2A27Pq1n50cMchmcaXadJhGrOqH5YmHdOCj5NSHzJYrsW0HPlpuAx/ECMeIZYDh6RMqaFM2DXzdKX9NmmyqzJ3o/0lkk/N97gfVRLW5hA29yeAwaCViZNCP8iC9aO0q9fQojoa7NQnAtw==", "signatureVersion": 1}], "signed": {"appId": "com.lge.test", "created": "20140509", "localizedAppNames": {"": "LG Remote App", "ko-KR": "\ub9ac\ubaa8\ucee8 \uc571", "zxx-XX": "\u041b\u0413 R\u044d\u043cot\u044d A\u041f\u041f"}, "localizedVendorNames": {"": "LG Electronics"}, "permissions": ["TEST_SECURE", "CONTROL_INPUT_TEXT", "CONTROL_MOUSE_AND_KEYBOARD", "READ_INSTALLED_APPS", "READ_LGE_SDX", "READ_NOTIFICATIONS", "SEARCH", "WRITE_SETTINGS", "WRITE_NOTIFICATION_ALERT", "CONTROL_POWER", "READ_CURRENT_CHANNEL", "READ_RUNNING_APPS", "READ_UPDATE_INFO", "UPDATE_FROM_REMOTE_APP", "READ_LGE_TV_INPUT_EVENTS", "READ_TV_CURRENT_TIME"], "serial": "2f930e2d2cfe083771f68e4fe7bb07", "vendorId": "com.lge"}};
const TOP='emk-karaoke/v1/';
let cfg={rooms:[],tv:null,key:null,broker:'mqtts://broker.hivemq.com:8883'};
try{Object.assign(cfg,JSON.parse(fs.readFileSync(CFG_FILE,'utf8')))}catch(e){}
function save(){fs.writeFileSync(CFG_FILE,JSON.stringify(cfg,null,2))}
function log(){console.log(new Date().toLocaleTimeString('th-TH'),...arguments)}
const argv=process.argv.slice(2);
for(let i=0;i<argv.length;i++){
  if(argv[i]==='--room'){argv[i+1].split(',').forEach(r=>{r=r.trim().toLowerCase();if(/^[a-z0-9]{4,32}$/.test(r)&&cfg.rooms.indexOf(r)<0)cfg.rooms.push(r)});i++}
  else if(argv[i]==='--tv'){cfg.tv=argv[++i];cfg.key=null}
  else if(argv[i]==='--broker'){cfg.broker=argv[++i]}
  else if(argv[i]==='--find'){cfg._findOnly=true}
}

// ---------- หา ทีวี ในวง LAN (SSDP) ----------
function httpGet(url,ms){return new Promise(res=>{const r=http.get(url,{timeout:ms||3000},x=>{let d='';x.on('data',c=>d+=c);x.on('end',()=>res(d))});r.on('error',()=>res(''));r.on('timeout',()=>{r.destroy();res('')})})}
function portOpen(ip,port){return new Promise(res=>{const s=net.connect({host:ip,port,timeout:1500});s.on('connect',()=>{s.destroy();res(true)});s.on('error',()=>res(false));s.on('timeout',()=>{s.destroy();res(false)})})}
async function discover(){
  const found={};const sock=dgram.createSocket({type:'udp4',reuseAddr:true});
  const targets=['urn:lge-com:service:webos-second-screen:1','urn:schemas-upnp-org:device:MediaRenderer:1','udap:rootservice','ssdp:all'];
  sock.on('message',(m,ri)=>{const s=m.toString();const loc=(s.match(/LOCATION:\s*(\S+)/i)||[])[1];const srv=(s.match(/SERVER:\s*(.+)/i)||[])[1]||'';
    if(!found[ri.address])found[ri.address]={ip:ri.address,locs:new Set(),server:''};if(loc)found[ri.address].locs.add(loc);if(srv)found[ri.address].server=srv.trim()});
  await new Promise(r=>sock.bind(0,r));
  for(const st of targets){const q=Buffer.from('M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 2\r\nST: '+st+'\r\n\r\n');sock.send(q,1900,'239.255.255.250')}
  await new Promise(r=>setTimeout(r,3500));sock.close();
  const out=[];
  for(const ip in found){const f=found[ip];let name='',model='',maker='';
    for(const l of f.locs){const x=await httpGet(l);if(!x)continue;const g=t=>(x.match(new RegExp('<'+t+'>([^<]*)</'+t+'>','i'))||[])[1]||'';
      maker=maker||g('manufacturer');name=name||g('friendlyName');model=model||g('modelName')+(g('modelNumber')?' '+g('modelNumber'):'')}
    const lg=/lg/i.test(maker+' '+f.server+' '+name);if(!lg)continue;
    const p3000=await portOpen(ip,3000),p3001=await portOpen(ip,3001),p8080=await portOpen(ip,8080);
    out.push({ip,name,model:model.trim(),server:f.server,webos:/webos/i.test(f.server)||p3000||p3001,p3000,p3001,netcast:p8080&&!(p3000||p3001)})}
  return out;
}

// ---------- WebSocket แบบเล็ก (ไปหาทีวี ใช้ใบรับรองของทีวีเองได้) ----------
function wsConnect(host,port,secure,onMsg,onClose){
  return new Promise((resolve,reject)=>{
    const key=crypto.randomBytes(16).toString('base64');
    const s=secure?tls.connect({host,port,rejectUnauthorized:false,timeout:5000}):net.connect({host,port,timeout:5000});
    let buf=Buffer.alloc(0),open=false,done=false;
    const fail=e=>{if(!done){done=true;reject(e)}};
    s.on(secure?'secureConnect':'connect',()=>{s.setTimeout(0);s.write('GET / HTTP/1.1\r\nHost: '+host+':'+port+'\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: '+key+'\r\nSec-WebSocket-Version: 13\r\n\r\n')});
    s.on('timeout',()=>{s.destroy();fail(new Error('timeout'))});
    s.on('error',e=>{fail(e);if(open)onClose()});
    s.on('close',()=>{if(open){open=false;onClose()}else fail(new Error('closed'))});
    s.on('data',d=>{buf=Buffer.concat([buf,d]);
      if(!open){const i=buf.indexOf('\r\n\r\n');if(i<0)return;const head=buf.slice(0,i).toString();buf=buf.slice(i+4);
        if(!/^HTTP\/1\.1 101/.test(head)){s.destroy();return fail(new Error('upgrade: '+head.split('\r\n')[0]))}
        open=true;done=true;resolve({send:t=>{const p=Buffer.from(t);const mask=crypto.randomBytes(4);let h;
          if(p.length<126)h=Buffer.from([0x81,0x80|p.length]);else if(p.length<65536){h=Buffer.alloc(4);h[0]=0x81;h[1]=0x80|126;h.writeUInt16BE(p.length,2)}else{h=Buffer.alloc(10);h[0]=0x81;h[1]=0x80|127;h.writeBigUInt64BE(BigInt(p.length),2)}
          const m=Buffer.alloc(p.length);for(let j=0;j<p.length;j++)m[j]=p[j]^mask[j&3];s.write(Buffer.concat([h,mask,m]))},close:()=>s.destroy()})}
      while(open&&buf.length>=2){let len=buf[1]&127,off=2;if(len===126){if(buf.length<4)return;len=buf.readUInt16BE(2);off=4}else if(len===127){if(buf.length<10)return;len=Number(buf.readBigUInt64BE(2));off=10}
        const masked=buf[1]&128;if(masked)off+=4;if(buf.length<off+len)return;let p=buf.slice(off,off+len);if(masked){const mk=buf.slice(off-4,off);p=Buffer.from(p.map((b,j)=>b^mk[j&3]))}
        const op=buf[0]&15;buf=buf.slice(off+len);if(op===1)onMsg(p.toString());else if(op===8){s.destroy()}else if(op===9){s.write(Buffer.from([0x8a,0x80,0,0,0,0]))}}
    });
  });
}

// ---------- ทีวี LG webOS ----------
const TV={ws:null,on:false,vol:null,muted:false,inputs:[],cur:'',model:'',pending:{},n:0,busy:false};
function tvReq(uri,payload){return new Promise((res,rej)=>{if(!TV.ws)return rej(new Error('tv offline'));const id='q'+(++TV.n);TV.pending[id]={res,rej};
  TV.ws.send(JSON.stringify({type:'request',id,uri:'ssap://'+uri,payload:payload||{}}));setTimeout(()=>{if(TV.pending[id]){delete TV.pending[id];rej(new Error('timeout '+uri))}},8000)})}
async function tvConnect(){
  if(TV.ws||TV.busy||!cfg.tv)return;TV.busy=true;
  let regDone,regFail;const reg=new Promise((a,b)=>{regDone=a;regFail=b});
  const onMsg=t=>{let m;try{m=JSON.parse(t)}catch(e){return}
    if(m.id==='reg0'){
      if(m.type==='response'&&m.payload&&m.payload.pairingType==='PROMPT'){log('>>> ที่ทีวีจะขึ้นคำถามขอจับคู่ ให้กด "ยอมรับ" (Accept / อนุญาต) ด้วยรีโมททีวี');return}
      if(m.type==='registered'){if(m.payload&&m.payload['client-key']&&m.payload['client-key']!==cfg.key){cfg.key=m.payload['client-key'];save();log('จับคู่ทีวีสำเร็จ จำไว้แล้ว ครั้งหน้าไม่ต้องกดที่ทีวีอีก')}regDone();return}
      if(m.type==='error'){regFail(new Error(m.error||'register error'));return}
    }
    const p=TV.pending[m.id];if(p){delete TV.pending[m.id];if(m.type==='error'||(m.payload&&m.payload.returnValue===false))p.rej(new Error(m.error||(m.payload&&m.payload.errorText)||'error'));else p.res(m.payload||{})}
    if(m.id==='subVol'&&m.payload){readVol(m.payload);publish()}
  };
  const onClose=()=>{TV.ws=null;TV.on=false;log('หลุดจากทีวี (ทีวีปิดอยู่หรือไม่อยู่ในวง LAN)');publish()};
  try{
    let ws=null;
    for(const [port,sec] of [[3000,false],[3001,true]]){try{ws=await wsConnect(cfg.tv,port,sec,onMsg,onClose);break}catch(e){}}
    if(!ws)throw new Error('ต่อทีวีไม่ได้ที่ '+cfg.tv+' (พอร์ต 3000/3001) ทีวีปิดอยู่ หรือยังไม่ได้เปิด LG Connect Apps');
    TV.ws=ws;
    const pay={forcePairing:false,pairingType:'PROMPT',manifest:JSON.parse(JSON.stringify(MANIFEST))};if(cfg.key)pay['client-key']=cfg.key;
    ws.send(JSON.stringify({type:'register',id:'reg0',payload:pay}));
    await Promise.race([reg,new Promise((a,b)=>setTimeout(()=>b(new Error('ไม่ได้กดยอมรับที่ทีวีภายใน 60 วินาที')),60000))]).catch(async e=>{
      // เฟิร์มแวร์บางรุ่นไม่รับลายเซ็น: ลองแบบไม่เซ็น
      if(/ยอมรับ/.test(e.message))throw e;
      const m=JSON.parse(JSON.stringify(MANIFEST));m.permissions=Array.from(new Set(m.permissions.concat(m.signed.permissions))).sort();delete m.signatures;delete m.signed;
      const p2={forcePairing:false,pairingType:'PROMPT',manifest:m};if(cfg.key)p2['client-key']=cfg.key;
      let d2,f2;const r2=new Promise((a,b)=>{d2=a;f2=b});regDone=d2;regFail=f2;ws.send(JSON.stringify({type:'register',id:'reg0',payload:p2}));
      await Promise.race([r2,new Promise((a,b)=>setTimeout(()=>b(new Error('ไม่ได้กดยอมรับที่ทีวีภายใน 60 วินาที')),60000))]);
    });
    TV.on=true;log('ต่อทีวีแล้ว',cfg.tv);
    ws.send(JSON.stringify({type:'subscribe',id:'subVol',uri:'ssap://audio/getVolume'}));
    try{readVol(await tvReq('audio/getVolume'))}catch(e){}
    try{const r=await tvReq('tv/getExternalInputList');TV.inputs=(r.devices||[]).map(d=>({id:d.id,label:d.label||d.id}))}catch(e){log('อ่านรายการช่อง HDMI ไม่ได้:',e.message)}
    try{const r=await tvReq('com.webos.applicationManager/getForegroundAppInfo');TV.cur=r.appId||''}catch(e){}
    try{const r=await tvReq('system/getSystemInfo');TV.model=r.modelName||''}catch(e){}
    publish();
  }catch(e){if(TV.ws){TV.ws.close();TV.ws=null}TV.on=false;log(e.message)}
  finally{TV.busy=false}
}
function readVol(p){const v=p.volumeStatus?p.volumeStatus.volume:p.volume;if(typeof v==='number')TV.vol=v;const mu=p.volumeStatus?p.volumeStatus.muteStatus:p.muted;if(typeof mu==='boolean')TV.muted=mu}

// ---------- MQTT แบบเล็ก (TLS ไปหา broker เดียวกับหน้าเว็บ) ----------
const MQ={s:null,ok:false,pid:1,buf:Buffer.alloc(0)};
function mqStr(t){const b=Buffer.from(t);const l=Buffer.alloc(2);l.writeUInt16BE(b.length);return Buffer.concat([l,b])}
function mqLen(n){const o=[];do{let d=n%128;n=Math.floor(n/128);if(n>0)d|=128;o.push(d)}while(n>0);return Buffer.from(o)}
function mqSend(type,body){if(MQ.s&&!MQ.s.destroyed)MQ.s.write(Buffer.concat([Buffer.from([type]),mqLen(body.length),body]))}
function mqPub(topic,msg,retain){mqSend(0x30|(retain?1:0),Buffer.concat([mqStr(topic),Buffer.from(msg)]))}
function mqConnect(){
  const u=new URL(cfg.broker);const secure=u.protocol==='mqtts:';const port=+u.port||(secure?8883:1883);
  const s=secure?tls.connect({host:u.hostname,port,servername:u.hostname}):net.connect({host:u.hostname,port});MQ.s=s;MQ.buf=Buffer.alloc(0);
  s.on(secure?'secureConnect':'connect',()=>{
    const cid='emk-tvbridge-'+crypto.randomBytes(4).toString('hex');
    const body=Buffer.concat([mqStr('MQTT'),Buffer.from([4,0x02]),Buffer.from([0,60]),mqStr(cid)]);mqSend(0x10,body)});
  s.on('data',d=>{MQ.buf=Buffer.concat([MQ.buf,d]);
    for(;;){if(MQ.buf.length<2)return;let mul=1,len=0,i=1,b;do{if(i>=MQ.buf.length)return;b=MQ.buf[i++];len+=(b&127)*mul;mul*=128}while(b&128);
      if(MQ.buf.length<i+len)return;const type=MQ.buf[0]>>4,flags=MQ.buf[0]&15,p=MQ.buf.slice(i,i+len);MQ.buf=MQ.buf.slice(i+len);
      if(type===2){MQ.ok=true;log('ต่อเซิร์ฟเวอร์ข้อความแล้ว ฟังห้อง:',cfg.rooms.join(', '));const subs=cfg.rooms.map(r=>Buffer.concat([mqStr(TOP+r+'/cmd'),Buffer.from([0])]));
        const id=Buffer.alloc(2);id.writeUInt16BE(MQ.pid++);mqSend(0x82,Buffer.concat([id].concat(subs)));publish()}
      else if(type===3){const tl=p.readUInt16BE(0);const topic=p.slice(2,2+tl).toString();let o=2+tl;const qos=(flags>>1)&3;if(qos){const id=p.slice(o,o+2);o+=2;mqSend(qos===1?0x40:0x50,id)}onCmd(topic,p.slice(o).toString())}
    }});
  const again=()=>{if(MQ.s!==s)return;MQ.ok=false;MQ.s=null;log('หลุดจากเซิร์ฟเวอร์ข้อความ จะต่อใหม่ใน 5 วินาที');setTimeout(mqConnect,5000)};
  s.on('error',e=>log('MQTT:',e.message));s.on('close',again);
}
setInterval(()=>{if(MQ.ok)mqSend(0xc0,Buffer.alloc(0))},30000);

// ---------- รับคำสั่ง ----------
const seen={};
function publish(msg){if(!MQ.ok)return;const st=JSON.stringify({on:TV.on,vol:TV.vol,muted:TV.muted,inputs:TV.inputs,cur:TV.cur,model:TV.model,ts:Date.now(),msg:msg||''});
  cfg.rooms.forEach(r=>mqPub(TOP+r+'/tvhw',st,true))}
async function onCmd(topic,raw){
  const room=topic.split('/')[2];if(cfg.rooms.indexOf(room)<0)return;
  let c;try{c=JSON.parse(raw)}catch(e){return}if(!c||c.type!=='tvhw')return;
  if(c.cid){if(seen[c.cid])return;seen[c.cid]=Date.now()}
  log('คำสั่งจากห้อง',room+':',c.a,c.d||c.id||'');
  if(!TV.on){await tvConnect();if(!TV.on)return publish('ทีวีปิดอยู่ หรือยังต่อไม่ได้')}
  try{
    if(c.a==='vol'){const d=Math.max(-10,Math.min(10,+c.d||0));let v=TV.vol;if(typeof v!=='number'){readVol(await tvReq('audio/getVolume'));v=TV.vol}
      const nv=Math.max(0,Math.min(100,(v||0)+d));if(TV.muted)await tvReq('audio/setMute',{mute:false});await tvReq('audio/setVolume',{volume:nv});TV.vol=nv;TV.muted=false;publish('เสียงทีวี '+nv)}
    else if(c.a==='mute'){await tvReq('audio/setMute',{mute:!TV.muted});TV.muted=!TV.muted;publish(TV.muted?'ปิดเสียงทีวี':'เปิดเสียงทีวี')}
    else if(c.a==='input'&&TV.inputs.some(x=>x.id===c.id)){await tvReq('tv/switchInput',{inputId:c.id});TV.cur=c.id;publish('เปลี่ยนเป็น '+((TV.inputs.find(x=>x.id===c.id)||{}).label||c.id))}
    else if(c.a==='youtube'){await tvReq('system.launcher/launch',{id:'youtube.leanback.v4'});TV.cur='youtube.leanback.v4';publish('เปิดแอป YouTube')}
    else if(c.a==='off'){await tvReq('system/turnOff');TV.on=false;publish('ปิดทีวีแล้ว')}
    else if(c.a==='refresh'){publish()}
  }catch(e){log('สั่งทีวีไม่สำเร็จ:',e.message);publish('สั่งทีวีไม่สำเร็จ')}
}
setInterval(()=>{const t=Date.now()-600000;for(const k in seen)if(seen[k]<t)delete seen[k]},60000);

// ---------- เริ่ม ----------
(async()=>{
  log('ตัวกลางทีวีคาราโอเกะ เริ่มทำงาน');
  if(cfg._findOnly||!cfg.tv){log('กำลังหาทีวี LG ในวง LAN...');const list=await discover();
    if(!list.length){log('ไม่เจอทีวี LG ในวง LAN เช็กว่าทีวีเปิดอยู่และต่อเน็ตบ้านเดียวกับเครื่องนี้');if(cfg._findOnly)process.exit(0);process.exit(1)}
    list.forEach(t=>log('เจอ:',t.ip,'|',t.name,'|',t.model,'|',t.server,'| webOS พอร์ต3000:',t.p3000,'3001:',t.p3001,'| พอร์ต8080:',t.netcast?'มี (อาจเป็น NetCast)':'-'));
    if(cfg._findOnly)process.exit(0);
    const w=list.filter(t=>t.p3000||t.p3001);
    if(!w.length){log('เจอทีวี LG แต่ไม่ได้เปิดพอร์ตสั่งงาน (3000/3001): ที่ทีวีให้เปิด LG Connect Apps แล้วรันใหม่ หรือถ้าเป็นรุ่น NetCast ตัวนี้ยังสั่งไม่ได้');process.exit(1)}
    if(w.length>1){log('เจอทีวีหลายเครื่อง ให้เลือกด้วย --tv <IP>');process.exit(1)}
    cfg.tv=w[0].ip;save();log('ใช้ทีวีที่',cfg.tv)}
  if(!cfg.rooms.length){log('ยังไม่ได้ตั้งห้อง ให้รันแบบ: node tvbridge.js --room <รหัสห้อง>');process.exit(1)}
  save();
  await tvConnect();
  mqConnect();
  setInterval(()=>{if(!TV.on)tvConnect();publish()},30000);
})();
