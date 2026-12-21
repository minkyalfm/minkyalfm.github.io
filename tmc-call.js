// TMC чалуу: студия менен коноктун ортосундагы байланыш (WebRTC + MQTT сигнал)
// Бул файл TMC 01v'де да, коноктун баракчасында да бирдей колдонулат.
(function (root) {
  'use strict';

  // TURN (Metered): мобилдик интернеттен түз туташпаганда үн ушул сервер аркылуу өтөт.
  // Паролду бул файлга ЖАЗБАЙБЫЗ: ал Supabase'тин "turn-credentials" функциясынан,
  // 4 саатка гана жарамдуу убактылуу болуп алынат (supabase/functions/turn-credentials).
  const TURN_URL = 'https://btqtlfopkcnmtkgdbcut.supabase.co/functions/v1/turn-credentials';
  const ICE = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun.relay.metered.ca:80' }
  ];
  // Убактылуу TURN маалыматын алып, ICE тизмесине кошот. Алынбаса — STUN менен эле иштейт.
  const turnReady = (typeof fetch === 'function' ? fetch(TURN_URL, { method: 'POST' })
    .then((r) => r.ok ? r.json() : null)
    .then((t) => { if (t && t.username && t.credential && Array.isArray(t.urls)) ICE.push({ urls: t.urls, username: t.username, credential: t.credential }); })
    .catch(() => {}) : Promise.resolve());
  // Бири-бирин табуу үчүн ачык MQTT серверлери. Үчөө тең бир убакта колдонулат:
  // бирөө иштебей калса, калгандары аркылуу байланыш уланат.
  const BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt', 'wss://test.mosquitto.org:8081'];
  const TOPIC = 'tmc-call/v1/';

  const te = new TextEncoder(), td = new TextDecoder();
  const mStr = (s) => { const b = te.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  const mLen = (n) => { const o = []; do { let d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 128; o.push(d); } while (n > 0); return o; };
  const mPkt = (h, body) => { const head = [h, ...mLen(body.length)]; const u = new Uint8Array(head.length + body.length); u.set(head, 0); u.set(body, head.length); return u; };
  const cat = (a, b) => { const u = new Uint8Array(a.length + b.length); u.set(a, 0); u.set(b, a.length); return u; };

  // Бир MQTT серверге туташуу
  class Broker {
    constructor(url, topic, onMsg, onChange) {
      this.url = url; this.topic = topic; this.onMsg = onMsg; this.onChange = onChange;
      this.ok = false; this.closed = false; this.connect();
    }
    connect() {
      if (this.closed) return;
      let ws;
      try { ws = new WebSocket(this.url, 'mqtt'); } catch (e) { this.retry(); return; }
      ws.binaryType = 'arraybuffer';
      this.ws = ws;
      let buf = new Uint8Array(0);
      ws.onopen = () => ws.send(mPkt(0x10, [...mStr('MQTT'), 4, 2, 0, 60, ...mStr('tmc' + Math.random().toString(36).slice(2, 14))]));
      ws.onmessage = (e) => {
        buf = cat(buf, new Uint8Array(e.data));
        for (;;) {
          if (buf.length < 2) return;
          let i = 1, m = 1, L = 0, b;
          do { if (i >= buf.length) return; b = buf[i++]; L += (b & 127) * m; m *= 128; } while (b & 128);
          if (buf.length < i + L) return;
          const h = buf[0], body = buf.slice(i, i + L);
          buf = buf.slice(i + L);
          const t = h & 0xf0;
          if (t === 0x20) { // CONNACK
            if (body[1] !== 0) { try { ws.close(); } catch {} return; }
            ws.send(mPkt(0x82, [0, 1, ...mStr(this.topic), 0]));
          } else if (t === 0x90) { // SUBACK
            this.ok = true; this.onChange();
          } else if (t === 0x30) { // PUBLISH
            const tl = (body[0] << 8) | body[1];
            let off = 2 + tl; if (h & 0x06) off += 2;
            try { this.onMsg(JSON.parse(td.decode(body.slice(off)))); } catch {}
          }
        }
      };
      ws.onclose = () => { const was = this.ok; this.ok = false; clearInterval(this.ping); if (was) this.onChange(); this.retry(); };
      ws.onerror = () => {};
      clearInterval(this.ping);
      this.ping = setInterval(() => { if (ws.readyState === 1) ws.send(new Uint8Array([0xc0, 0])); }, 30000);
    }
    retry() { if (!this.closed) setTimeout(() => this.connect(), 3000); }
    publish(topic, text) {
      if (!this.ok || !this.ws || this.ws.readyState !== 1) return false;
      this.ws.send(mPkt(0x30, [...mStr(topic), ...te.encode(text)]));
      return true;
    }
    close() { this.closed = true; clearInterval(this.ping); try { this.ws.send(new Uint8Array([0xe0, 0])); this.ws.close(); } catch {} }
  }

  // Сигнал: бири-бирин табуу үчүн кыска билдирүүлөр (OFFER / ANSWER / CANDIDATE)
  class Signal {
    constructor(id, onMessage) {
      this.id = id;
      this.onMessage = onMessage;
      this.onState = () => {};
      this.ready = false;
      this.queue = [];
      this.seen = new Set();
      const list = root.TMC_BROKERS || BROKERS;
      this.brokers = list.map((u) => new Broker(u, TOPIC + id, (m) => this.receive(m), () => this.change()));
    }
    change() {
      const ok = this.brokers.some((b) => b.ok);
      if (ok === this.ready) return;
      this.ready = ok;
      this.onState(ok ? 'open' : 'closed');
      if (ok) { const q = this.queue; this.queue = []; q.forEach((x) => this.send(x.type, x.dst, x.payload)); }
    }
    receive(m) {
      if (!m || !m.mid || this.seen.has(m.mid)) return; // бир эле билдирүү бир нече серверден келет
      this.seen.add(m.mid);
      if (this.seen.size > 500) this.seen = new Set([...this.seen].slice(-200));
      if (['OFFER', 'ANSWER', 'CANDIDATE', 'LEAVE', 'RMETA', 'RCH', 'RDONE', 'RNEED', 'ROK', 'RERR'].includes(m.type)) this.onMessage(m);
    }
    send(type, dst, payload) {
      if (!this.ready) { this.queue.push({ type, dst, payload }); return; }
      const text = JSON.stringify({ type, src: this.id, dst, payload, mid: Math.random().toString(36).slice(2) + Date.now().toString(36) });
      let sent = false;
      this.brokers.forEach((b) => { if (b.publish(TOPIC + dst, text)) sent = true; });
      if (!sent) this.queue.push({ type, dst, payload });
    }
    close() { this.brokers.forEach((b) => b.close()); }
  }

  // Opus'ту студия сапатына коюу: 128 кбит/сек, толук тилке, DTX өчүк
  function hiQualitySdp(sdp) {
    const m = sdp.match(/a=rtpmap:(\d+) opus\/48000/i);
    if (!m) return sdp;
    const pt = m[1];
    const re = new RegExp('a=fmtp:' + pt + ' ([^\\r\\n]*)');
    const extra = 'maxaveragebitrate=128000;stereo=0;sprop-stereo=0;usedtx=0;useinbandfec=1;maxplaybackrate=48000';
    if (re.test(sdp)) return sdp.replace(re, (all, params) => 'a=fmtp:' + pt + ' ' + params.split(';').filter((p) => !/^(maxaveragebitrate|stereo|sprop-stereo|usedtx|useinbandfec|maxplaybackrate)=/.test(p.trim())).concat(extra).join(';'));
    return sdp.replace(/(a=rtpmap:\d+ opus\/48000[^\r\n]*\r?\n)/i, '$1a=fmtp:' + pt + ' ' + extra + '\r\n');
  }

  async function setBitrate(pc, bps) {
    for (const s of pc.getSenders()) {
      if (!s.track || s.track.kind !== 'audio') continue;
      try { const p = s.getParameters(); if (!p.encodings || !p.encodings.length) p.encodings = [{}]; p.encodings[0].maxBitrate = bps; await s.setParameters(p); } catch {}
    }
  }
  // Байланыш TURN сервер аркылуу өтсө — үн жеңилирээк (48 кбит/сек) жиберилет, бекер көлөм көпкө жетет
  async function viaRelay(pc) {
    try {
      const st = await pc.getStats();
      let pair = null;
      st.forEach((r) => { if (r.type === 'transport' && r.selectedCandidatePairId) pair = st.get(r.selectedCandidatePairId); });
      if (!pair) st.forEach((r) => { if (r.type === 'candidate-pair' && (r.selected || (r.nominated && r.state === 'succeeded'))) pair = pair || r; });
      if (!pair) return false;
      const l = st.get(pair.localCandidateId), r = st.get(pair.remoteCandidateId);
      return (l && l.candidateType === 'relay') || (r && r.candidateType === 'relay');
    } catch { return false; }
  }
  function watchRelay(pc) {
    const check = async () => {
      if (pc.connectionState !== 'connected') return;
      const relay = await viaRelay(pc);
      pc.tmcRelay = relay;
      await setBitrate(pc, relay ? 48000 : 128000);
    };
    pc.addEventListener('connectionstatechange', check);
    check();
  }
  async function boostSenders(pc) {
    if (!pc.tmcWatch) { pc.tmcWatch = true; watchRelay(pc); }
    for (const s of pc.getSenders()) {
      if (!s.track || s.track.kind !== 'audio') continue;
      try {
        const p = s.getParameters();
        if (!p.encodings || !p.encodings.length) p.encodings = [{}];
        p.encodings[0].maxBitrate = pc.tmcRelay ? 48000 : 128000;
        await s.setParameters(p);
      } catch {}
    }
  }

  function randomId(prefix, n) {
    const a = 'abcdefghijkmnopqrstuvwxyz23456789';
    let s = '';
    for (let i = 0; i < (n || 10); i++) s += a[Math.floor(Math.random() * a.length)];
    return prefix + s;
  }

  root.TmcCall = { Signal, ICE, turnReady, hiQualitySdp, boostSenders, randomId };
})(typeof window !== 'undefined' ? window : globalThis);
