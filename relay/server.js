// ตัวกลางคาราโอเกะ: รับคิวจากมือถือ (MQTT) แล้วสั่งแอป YouTube ในทีวีผ่านระบบ "ลิงก์ด้วยรหัสทีวี"
'use strict';
const http = require('http');
const crypto = require('crypto');
const mqtt = require('mqtt');

const API = process.env.YT_API || 'https://www.youtube.com/api/lounge';
const BROKER = process.env.BROKER || 'mqtt://broker.hivemq.com:1883';
const PORT = process.env.PORT || 10000;
const NAME = 'Karaoke Queue';
const rooms = {};
const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString(), ...a);

async function postForm(url, data, headers) {
  return fetch(url, {
    method: 'POST',
    headers: Object.assign({ 'Content-Type': 'application/x-www-form-urlencoded' }, headers || {}),
    body: new URLSearchParams(data).toString(),
  });
}
async function pairCode(code) {
  const r = await postForm(API + '/pairing/get_screen', { pairing_code: code });
  const t = await r.text();
  if (!r.ok) throw new Error('จับคู่ไม่สำเร็จ (HTTP ' + r.status + ')');
  const j = JSON.parse(t);
  if (!j.screen || !j.screen.screenId) throw new Error('จับคู่ไม่สำเร็จ (ไม่มีข้อมูลทีวี)');
  return j.screen;
}
async function loungeToken(screenId) {
  const r = await postForm(API + '/pairing/get_lounge_token_batch', { screen_ids: screenId });
  const t = await r.text();
  if (!r.ok) throw new Error('ขอสิทธิ์ทีวีไม่ได้ (HTTP ' + r.status + ')');
  const s = (JSON.parse(t).screens || [])[0];
  if (!s || !s.loungeToken) throw new Error('ขอสิทธิ์ทีวีไม่ได้');
  return s.loungeToken;
}

// แยกข้อความจากสตรีม: "<ความยาว>\n[ ...json... ]" ต่อกันไปเรื่อยๆ (หาวงเล็บปิดเอง ไม่พึ่งความยาว)
function takeChunks(buf, onArr) {
  for (;;) {
    const s = buf.indexOf('[');
    if (s < 0) return buf.length > 64 ? '' : buf;
    let depth = 0, inStr = false, esc = false, end = -1;
    for (let i = s; i < buf.length; i++) {
      const ch = buf[i];
      if (inStr) { if (esc) esc = false; else if (ch === '\\') esc = true; else if (ch === '"') inStr = false; continue; }
      if (ch === '"') inStr = true;
      else if (ch === '[') depth++;
      else if (ch === ']') { depth--; if (depth === 0) { end = i; break; } }
    }
    if (end < 0) return buf.slice(s);
    try { onArr(JSON.parse(buf.slice(s, end + 1))); } catch (e) { log('parse error', e.message); }
    buf = buf.slice(end + 1);
  }
}

class Lounge {
  constructor(screenId, onEvent) {
    this.screenId = screenId; this.onEvent = onEvent;
    this.deviceId = crypto.randomUUID();
    this.alive = true; this.ok = false; this.err = ''; this.tvName = '';
    this.run();
  }
  handleArr(arr) {
    for (const item of arr) {
      if (!Array.isArray(item) || !Array.isArray(item[1])) continue;
      this.aid = item[0];
      const [name, ...args] = item[1];
      if (name === 'c') this.sid = args[0];
      else if (name === 'S') this.gs = args[0];
      else if (name === 'loungeScreenDisconnected') {
        const why = (args[0] && args[0].reason) || '';
        log('tv disconnected us', why);
        this.ok = false; this.dropped = true;
        this.err = 'ทีวีตัดการเชื่อมต่อ' + (why ? ' (' + why + ')' : '');
        if (this.abort) this.abort.abort();
        try { this.onEvent('__dropped', {}); } catch (e) {}
      }
      else if (name !== 'noop') { try { this.onEvent(name, args[0] || {}); } catch (e) { log('event err', e.message); } }
    }
  }
  async bind() {
    this.token = await loungeToken(this.screenId);
    this.sid = null; this.gs = null; this.aid = 0; this.ofs = 1; this.dropped = false;
    const q = new URLSearchParams({ RID: '1', VER: '8', CVER: '1', auth_failure_option: 'send_error' });
    // ช่องเดียวกับไลบรารี pyytlounge ที่ใช้งานได้จริงกับทีวี (theme=cl / magnaKey=cloudPairedDevice)
    const r = await postForm(API + '/bc/bind?' + q,
      { app: 'web', 'mdx-version': '3', name: NAME, id: this.deviceId, device: 'REMOTE_CONTROL',
        capabilities: 'que,dsdtr,atp,vsp', magnaKey: 'cloudPairedDevice', ui: 'false',
        deviceContext: 'user_agent=dunno&window_width_points=&window_height_points=&os_name=android&ms=',
        theme: 'cl', loungeIdToken: this.token });
    const t = await r.text();
    if (!r.ok) throw new Error('ต่อทีวีไม่ได้ (HTTP ' + r.status + ')');
    takeChunks(t, a => this.handleArr(a));
    if (this.dropped) throw new Error(this.err);
    if (!this.sid || !this.gs) throw new Error('ต่อทีวีไม่ได้ (ไม่ได้รหัสเซสชัน)');
    this.ok = true; this.err = '';
    log('lounge bound', this.screenId.slice(0, 6));
    try { this.onEvent('__bound', {}); } catch (e) {}
  }
  async run() {
    while (this.alive) {
      try {
        if (!this.ok) await this.bind();
        const q = new URLSearchParams({ name: NAME, loungeIdToken: this.token, SID: this.sid, AID: String(this.aid),
          gsessionid: this.gs, device: 'REMOTE_CONTROL', app: 'youtube-desktop', VER: '8', v: '2', RID: 'rpc', CI: '0', TYPE: 'xmlhttp' });
        const ac = new AbortController(); this.abort = ac;
        const tm = setTimeout(() => ac.abort(), 5 * 60 * 1000);
        const r = await fetch(API + '/bc/bind?' + q, { signal: ac.signal });
        if (!r.ok) { clearTimeout(tm); this.ok = false; log('poll HTTP', r.status); await sleep(1000); continue; }
        const reader = r.body.getReader(); const dec = new TextDecoder(); let buf = '';
        for (;;) { const { value, done } = await reader.read(); if (done) break; buf = takeChunks(buf + dec.decode(value, { stream: true }), a => this.handleArr(a)); }
        clearTimeout(tm);
        if (this.dropped) throw new Error(this.err);
      } catch (e) {
        if (!this.alive) break;
        this.ok = false; this.err = e.message; log('lounge err', e.message);
        await sleep(this.dropped ? 60000 : 15000);
      }
    }
  }
  async cmd(sc, params) {
    if (!this.ok) throw new Error(this.err || 'ยังไม่ได้ต่อกับทีวี');
    const q = new URLSearchParams({ name: NAME, loungeIdToken: this.token, SID: this.sid, AID: String(this.aid),
      gsessionid: this.gs, device: 'REMOTE_CONTROL', app: 'youtube-desktop', VER: '8', v: '2', RID: String(this.ofs + 1) });
    const data = { count: '1', ofs: String(this.ofs), req0__sc: sc };
    for (const k in (params || {})) data['req0_' + k] = String(params[k]);
    this.ofs++;
    const r = await postForm(API + '/bc/bind?' + q, data, {});
    await r.text();
    if (!r.ok) { this.ok = false; if (this.abort) this.abort.abort(); throw new Error('ส่งคำสั่งไม่ได้ (HTTP ' + r.status + ')'); }
    log('cmd', sc, JSON.stringify(params || {}));
  }
  close() { this.alive = false; if (this.abort) this.abort.abort(); }
}

class Room {
  constructor(id, screenId, tvName) {
    this.id = id; this.screenId = screenId; this.tvName = tvName || '';
    this.TOP = 'emk-karaoke/v1/' + id + '/';
    this.state = { now: null, queue: [], paused: false };
    this.seen = {}; this.restored = false; this.lastPing = Date.now();
    this.lastVid = ''; this.setAt = 0; this.endAt = 0;
    this.lounge = new Lounge(screenId, (n, a) => this.onTv(n, a));
    const c = this.mq = mqtt.connect(BROKER, { clientId: 'relay-' + id + '-' + crypto.randomBytes(3).toString('hex'),
      keepalive: 30, reconnectPeriod: 3000, will: { topic: this.TOP + 'tv', payload: '0', retain: true, qos: 1 } });
    c.on('connect', () => {
      c.subscribe([this.TOP + 'cmd', this.TOP + 'state'], { qos: 1 });
      c.publish(this.TOP + 'tv', '1', { retain: true, qos: 1 });
      setTimeout(() => { if (!this.restored) { this.restored = true; this.publish(); } }, 3000);
    });
    c.on('message', (t, m) => {
      const s = m.toString();
      if (t === this.TOP + 'state') {
        if (!this.restored) {
          this.restored = true; c.unsubscribe(this.TOP + 'state');
          try { const j = JSON.parse(s); if (j && j.queue) this.state = { now: j.now || null, queue: j.queue, paused: false }; } catch (e) {}
          log('room', id, 'restored queue', this.state.queue.length);
          this.publish();
        }
        return;
      }
      let cmd; try { cmd = JSON.parse(s); } catch (e) { return; }
      this.handle(cmd);
    });
    this.hb = setInterval(() => {
      if (c.connected) { c.publish(this.TOP + 'tv', '1', { retain: true, qos: 1 }); this.publish(); }
      if (Date.now() - this.lastPing > 30 * 60 * 1000) this.close();
    }, 20000);
    log('room open', id);
  }
  info() { return { linked: this.lounge.ok, name: this.tvName, err: this.lounge.ok ? '' : this.lounge.err, vol: this.vol == null ? null : this.vol }; }
  publish() {
    if (!this.restored || !this.mq.connected) return;
    const st = this.state;
    this.mq.publish(this.TOP + 'state', JSON.stringify({ now: st.now, queue: st.queue, paused: st.paused, ts: Date.now(), relay: this.info() }), { retain: true, qos: 1 });
  }
  play(v) {
    this.setAt = Date.now(); this.lastVid = v;
    this.ct = 0; this.ctAt = Date.now(); this.dur = 0; this.playing = false; this.seekPend = null;
    return this.lounge.cmd('setPlaylist', { videoId: v }).catch(e => { this.lastErr = e.message; log('play err', e.message); });
  }
  playNext() {
    const st = this.state;
    st.now = st.queue.shift() || null; st.paused = false;
    this.publish();
    if (st.now) this.play(st.now.v);
  }
  handle(c) {
    if (!c || !c.type) return;
    if (c.cid) { if (this.seen[c.cid]) return; this.seen[c.cid] = 1; }
    const st = this.state, q = st.queue;
    const i = q.findIndex(x => x.id === c.id);
    switch (c.type) {
      case 'add':
        if (!c.v) return;
        q.push({ id: crypto.randomBytes(4).toString('hex'), v: c.v, title: c.title || '', singer: c.singer || '', dur: +c.dur || 0, at: Date.now() });
        if (!st.now) { this.playNext(); return; }
        break;
      case 'remove': if (i >= 0) q.splice(i, 1); break;
      case 'move': {
        if (i < 0) break;
        const j = c.dir === 'top' ? 0 : i + (c.dir === 'up' ? -1 : 1);
        if (j < 0 || j >= q.length) break;
        q.splice(j, 0, q.splice(i, 1)[0]); break;
      }
      case 'playnow': if (i < 0) break; q.unshift(q.splice(i, 1)[0]); this.playNext(); return;
      case 'skip': this.playNext(); return;
      case 'pause':
        if (!st.now) break;
        this.lounge.cmd(st.paused ? 'play' : 'pause').catch(() => {});
        st.paused = !st.paused; break;
      case 'restart': if (st.now) this.lounge.cmd('seekTo', { newTime: 0 }).catch(() => {}); break;
      case 'clear': st.queue = []; break;
      case 'vol': this.stepVol(+c.d || 0); return;
      case 'fwd': this.fwd(+c.s || 10); return;
    }
    this.publish();
  }
  // เลื่อนเพลงไปข้างหน้า (ข้ามอินโทร) กดรัวได้ รวมเป็นครั้งเดียว ไม่เลยจนจบเพลง
  async fwd(sec) {
    sec = Math.max(1, Math.min(60, Math.round(sec)));
    if (!this.state.now) return;
    if (this.seekPend == null && !this.ctAt) { await this.lounge.cmd('getNowPlaying').catch(() => {}); await sleep(1200); }
    const est = this.ct + (this.playing ? (Date.now() - this.ctAt) / 1000 : 0);
    const base = this.seekPend != null ? this.seekPend : (est || 0);
    let t = base + sec;
    if (this.dur > 0) t = Math.min(t, this.dur - 5);
    if (t <= base) return;
    this.seekPend = t;
    clearTimeout(this.seekT);
    this.seekT = setTimeout(() => {
      const x = Math.round(this.seekPend); this.seekPend = null;
      this.ct = x; this.ctAt = Date.now();
      log('seek', this.id, x, 'dur', this.dur);
      this.lounge.cmd('seekTo', { newTime: String(x) }).catch(e => log('seek err', e.message));
    }, 500);
  }
  // ปรับเสียงทีละขั้น โดยตั้งจากระดับเสียงจริงที่ทีวีบอกมา
  async stepVol(d) {
    d = Math.max(-25, Math.min(25, Math.round(d)));
    if (!d) return;
    if (this.vol == null) { await this.lounge.cmd('getVolume').catch(() => {}); await sleep(1500); }
    if (this.vol == null) { log('vol unknown', this.id); return; }
    const v = Math.max(0, Math.min(100, this.vol + d));
    this.vol = v;
    this.publish();
    await this.lounge.cmd('setVolume', { volume: v }).catch(e => log('vol err', e.message));
  }
  onTv(name, a) {
    if (name === '__dropped') { this.publish(); return; }
    // เพิ่งต่อทีวีได้ (หรือต่อใหม่) และมีเพลงค้างอยู่ -> สั่งเล่นเพลงนั้น
    if (name === '__bound') {
      this.lounge.cmd('getVolume').catch(() => {});
      this.lounge.cmd('getNowPlaying').catch(() => {});
      this.publish();
      // รอทีวีบอกก่อนว่ากำลังเล่นอะไร (ตัวกลางเพิ่งรีสตาร์ท ทีวีอาจเล่นเพลงเดิมอยู่แล้ว) จะได้ไม่ตัดเพลงกลางคัน
      clearTimeout(this.bindT);
      this.bindT = setTimeout(() => { if (this.state.now && this.seenVid !== this.state.now.v) this.play(this.state.now.v); }, 5000);
      return;
    }
    if (name !== 'loungeStatus') log('tv', this.id, name, JSON.stringify(a).slice(0, 160));
    const st = this.state;
    if (name === 'onVolumeChanged' && a.volume != null && !isNaN(+a.volume)) { this.vol = +a.volume; this.publish(); return; }
    if (name === 'onStateChange' || name === 'nowPlaying') {
      const s = String(a.state);
      if (a.currentTime != null && !isNaN(+a.currentTime) && (name === 'onStateChange' || a.videoId)) { this.ct = +a.currentTime; this.ctAt = Date.now(); }
      if (+a.duration > 0) this.dur = +a.duration;
      if (a.state != null) this.playing = s === '1';
      if (name === 'nowPlaying' && a.videoId) {
        this.seenVid = a.videoId;
        // ทีวีเล่นคลิปอื่นต่อเอง (เพลงของเราจบแล้ว) -> ไปเพลงถัดไปในคิว
        if (st.now && a.videoId !== st.now.v && this.lastVid === st.now.v && Date.now() - this.setAt > 8000) { this.lastVid = a.videoId; this.playNext(); return; }
        this.lastVid = a.videoId;
      }
      if (s === '0' && st.now && Date.now() - this.setAt > 8000 && Date.now() - this.endAt > 5000) { this.endAt = Date.now(); this.playNext(); return; }
      if (s === '1' && st.paused) { st.paused = false; this.publish(); }
      if (s === '2' && !st.paused && st.now) { st.paused = true; this.publish(); }
    }
  }
  close() {
    log('room close', this.id);
    clearInterval(this.hb); this.lounge.close();
    try { this.mq.publish(this.TOP + 'tv', '0', { retain: true, qos: 1 }); this.mq.end(); } catch (e) {}
    delete rooms[this.id];
  }
}

function openRoom(id, screenId, tvName) {
  const r = rooms[id];
  if (r && r.screenId === screenId) return r;
  if (r) r.close();
  return (rooms[id] = new Room(id, screenId, tvName));
}

// ---------- ค้นเพลง: ถาม YouTube จากตัวกลาง (เร็วกว่าเซิร์ฟเวอร์ฟรีของคนอื่น) ----------
const YT_WEB = process.env.YT_WEB || 'https://www.youtube.com';
const searchCache = new Map();
const txt = t => t ? (t.simpleText || (t.runs || []).map(r => r.text).join('')) : '';
const durSec = s => { if (!s) return 0; return s.split(':').reduce((a, x) => a * 60 + (+x || 0), 0); };
function findVideos(o, out) {
  if (!o || typeof o !== 'object' || out.length >= 20) return;
  if (Array.isArray(o)) { for (const x of o) findVideos(x, out); return; }
  if (o.videoRenderer && o.videoRenderer.videoId) { out.push(o.videoRenderer); return; }
  for (const k in o) findVideos(o[k], out);
}
async function ytSearch(q) {
  const key = 'v2|' + q.toLowerCase();
  const hit = searchCache.get(key);
  if (hit && Date.now() - hit.at < 10 * 60 * 1000) return hit.items;
  const r = await fetch(YT_WEB + '/youtubei/v1/search?prettyPrint=false', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36', 'Accept-Language': 'th,en;q=0.8' },
    body: JSON.stringify({ context: { client: { clientName: 'WEB', clientVersion: '2.20241201.00.00', hl: 'th', gl: 'TH' } }, query: q, params: 'EgIQAQ%3D%3D' }),
    signal: AbortSignal.timeout(8000)
  });
  if (!r.ok) throw new Error('YouTube ตอบ HTTP ' + r.status);
  const raw = [];
  findVideos(await r.json(), raw);
  // ver: 'a' = ช่องศิลปินที่ YouTube ยืนยัน, 'v' = ช่องที่ YouTube ยืนยัน (เครื่องหมายถูก)
  const badge = v => { const st = JSON.stringify(v.ownerBadges || []); return /VERIFIED_ARTIST/.test(st) ? 'a' : /BADGE_STYLE_TYPE_VERIFIED/.test(st) ? 'v' : ''; };
  const items = raw.map(v => ({ v: v.videoId, title: txt(v.title), ch: txt(v.ownerText || v.longBylineText), dur: durSec(txt(v.lengthText)), ver: badge(v) }))
    .filter(x => /^[\w-]{11}$/.test(x.v) && x.title);
  searchCache.set(key, { at: Date.now(), items });
  if (searchCache.size > 300) searchCache.delete(searchCache.keys().next().value);
  return items;
}

const okId = s => typeof s === 'string' && /^[a-z0-9]{4,20}$/i.test(s);
http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  const send = (code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(obj));
  };
  try {
    if (u.pathname === '/pair') {
      const room = u.searchParams.get('room'), code = (u.searchParams.get('code') || '').replace(/\D/g, '');
      if (!okId(room) || code.length < 8) return send(400, { ok: false, err: 'รหัสไม่ครบ' });
      const scr = await pairCode(code);
      const r = openRoom(room, scr.screenId, scr.name);
      r.lastPing = Date.now();
      return send(200, { ok: true, s: scr.screenId, name: scr.name || '' });
    }
    if (u.pathname === '/ping') {
      const room = u.searchParams.get('room'), s = u.searchParams.get('s') || '';
      if (!okId(room)) return send(400, { ok: false });
      let r = rooms[room];
      if (!r && /^[\w-]{6,200}$/.test(s)) r = openRoom(room, s, u.searchParams.get('n') || '');
      if (r) r.lastPing = Date.now();
      return send(200, { ok: true, room: !!r, tv: r ? r.info() : null });
    }
    if (u.pathname === '/search') {
      const q = (u.searchParams.get('q') || '').trim().slice(0, 120);
      if (!q) return send(400, { ok: false, err: 'ไม่มีคำค้น' });
      const t0 = Date.now();
      const items = await ytSearch(q);
      log('search', JSON.stringify(q), items.length, (Date.now() - t0) + 'ms');
      return send(200, { ok: true, items });
    }
    send(200, { ok: true, app: 'karaoke-tv-relay', rooms: Object.keys(rooms).length });
  } catch (e) {
    log('http err', e.message);
    send(500, { ok: false, err: e.message });
  }
}).listen(PORT, () => log('listening', PORT));
