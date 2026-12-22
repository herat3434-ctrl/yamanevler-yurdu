/* Oyuncuları WebRTC ile (PeerJS) birbirine bağlar.
   Bir oyuncu "merkez" olur, herkesin durumunu toplayıp dağıtır. Merkez çıkarsa diğerleri yeni merkez seçer.
   Oyun kodu yalnızca room.peers(), room.onPeers() ve room.presence() kullanır. */
(() => {
  const oda = (new URLSearchParams(location.search).get('oda') || 'ana').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 20) || 'ana';
  const hubId = i => `yamanevler-yurdu-${oda}-${i}`, HUBS = 3, MAX = 11;
  const me = Math.random().toString(36).slice(2, 12) + Date.now().toString(36);
  const P = new Map([[me, { peer: me, sameTab: true, isMe: true, kind: 'viewer', guest: false, by: null, presence: {}, updatedAt: Date.now() }]]);
  const seqs = new Map();
  let seq = 0, role = '', peer = null, hub = null, conns = new Map(), heard = 0, run = 0, ready, lastTick = Date.now(), at = 0;
  const silent = {}; // cevap vermeyen merkezler, bir süre atlanır
  const opened = new Promise(r => ready = r), wait = ms => new Promise(r => setTimeout(r, ms));

  const valid = o => o && typeof o == 'object' && !Array.isArray(o) && JSON.stringify(o).length < 4096;
  function put(id, s, o) {
    if (typeof id != 'string' || id.length > 40 || id == me || typeof s != 'number' || !valid(o) || s <= (seqs.get(id) ?? -1)) return;
    if (!P.has(id) && P.size > MAX) return;
    seqs.set(id, s);
    P.set(id, { peer: id, sameTab: false, isMe: false, kind: 'viewer', guest: true, by: null, presence: o, updatedAt: Date.now() });
  }
  const drop = id => { if (id && id != me) P.delete(id); };

  function reset() {
    role = ''; hub = null; conns.clear();
    const p = peer; peer = null;
    try { p?.destroy(); } catch { }
  }
  // Sinyal sunucusuna bağlan
  const open = id => new Promise((ok, no) => {
    const p = id ? new Peer(id, window.PEER_OPTS || {}) : new Peer(window.PEER_OPTS || {});
    const t = setTimeout(() => { p.destroy(); no(Error('timeout')); }, 9000);
    p.on('open', () => { clearTimeout(t); ok(p); });
    p.on('error', e => { clearTimeout(t); if (!p.open) { p.destroy(); no(e); } });
  });
  // Merkeze bağlanmayı dene: true ise üyeyiz
  const join = (p, i) => new Promise(done => {
    const c = p.connect(hubId(i), { serialization: 'json', reliable: false });
    const end = ok => { clearTimeout(t); if (!ok) try { c.close(); } catch { } done(ok); };
    const t = setTimeout(() => end(false), 6500);
    p.on('error', e => { if (e.type == 'peer-unavailable') end(false); });
    c.on('open', () => c.send({ id: me, s: ++seq, o: P.get(me).presence }));
    c.on('data', d => {
      if (!d || typeof d != 'object') return;
      if (d.bye) { if (hub == c) { if (d.to >= 0) delete silent[d.to]; else drop(d.bye); start(); } else end(false); return; }
      if (!Array.isArray(d.ps)) return;
      heard = Date.now();
      if (!hub) { hub = c; at = i; end(true); }
      const here = new Set();
      for (const e of d.ps.slice(0, MAX + 1)) if (Array.isArray(e)) { here.add(e[0]); put(...e); }
      for (const id of P.keys()) if (id != me && !here.has(id) && Date.now() - P.get(id).updatedAt > 2500) drop(id);
    });
    c.on('close', () => { if (hub == c) start(); });
  });
  // İki ayrı grup oluştuysa küçük numaralı merkezde birleş
  const probe = (p, i) => {
    const c = p.connect(hubId(i), { serialization: 'json', reliable: false });
    const t = setTimeout(() => c.close(), 6000);
    c.on('data', d => { if (d?.ps && peer == p) { clearTimeout(t); delete silent[i]; leave(i); start(); } });
  };

  function serve(p) {
    role = 'merkez';
    p.on('connection', c => {
      if (conns.size >= MAX) return c.close();
      conns.set(c, '');
      c.on('data', d => {
        if (!d || typeof d.id != 'string') return;
        if (!conns.get(c)) conns.set(c, d.id);
        if (conns.get(c) == d.id) put(d.id, d.s, d.o);
      });
      c.on('close', () => { drop(conns.get(c)); conns.delete(c); });
      c.on('error', () => { });
    });
    // Sinyal sunucusu koparsa yeni gelenler için yeniden bağlan
    p.on('disconnected', () => { if (peer == p && !p.destroyed) setTimeout(() => { try { if (p.disconnected && !p.destroyed) p.reconnect(); } catch { } }, 1500); });
  }

  // Önce boş merkez yerini al; doluysa oradakine bağlan; o da susuyorsa sıradakine geç
  async function start() {
    const my = ++run; reset();
    for (let n = 0; my == run; n++) {
      if (document.hidden) return;
      try {
        await wait(n ? 500 + Math.random() * 1500 : Math.random() * 300);
        for (let i = 0; i < HUBS; i++) {
          if (my != run) return;
          let h = null;
          try { h = await open(hubId(i)); } catch (e) { if (e.type != 'unavailable-id') throw e; }
          if (my != run) return h?.destroy();
          if (h) { peer = h; at = i; serve(h); ready(); return; }
          if (silent[i] > Date.now()) continue;
          const p = await open();
          if (my != run) return p.destroy();
          const ok = await join(p, i);
          if (my != run) return p.destroy();
          if (ok) { peer = p; role = 'üye'; ready(); return; }
          p.destroy();
        }
      } catch { }
    }
  }
  setInterval(() => { if (role == 'merkez' && at > 0 && peer && !document.hidden) for (let i = 0; i < at; i++) probe(peer, i); }, 9000);

  const send = (c, m) => { try { if (c.open && (c.dataChannel?.bufferedAmount || 0) < 60000) c.send(m); } catch { } };
  setInterval(() => {
    const now = Date.now(), gap = now - lastTick; lastTick = now;
    if (document.hidden) return;
    if (gap > 5000) return start(); // telefon uykudan döndü
    for (const [id, p] of P) if (id != me && now - p.updatedAt > 7000) drop(id);
    const mine = P.get(me).presence; seq++;
    if (role == 'merkez') {
      const ps = [...P.values()].map(p => [p.peer, p.peer == me ? seq : seqs.get(p.peer), p.presence]);
      for (const c of conns.keys()) send(c, { ps });
    } else if (role == 'üye') {
      if (now - heard > 4000) { silent[at] = now + 12000; return start(); }
      send(hub, { id: me, s: seq, o: mine });
    }
  }, 66);
  const leave = to => {
    if (role == 'merkez') for (const c of conns.keys()) send(c, { bye: me, to });
    ++run; const p = peer; role = ''; hub = null; conns.clear(); peer = null;
    setTimeout(() => { try { p?.destroy(); } catch { } }, 150);
  };
  document.addEventListener('visibilitychange', () => { if (document.hidden) leave(); else { lastTick = Date.now(); start(); } });
  addEventListener('pagehide', () => leave());
  addEventListener('pageshow', e => { if (e.persisted) { lastTick = Date.now(); start(); } });

  const room = {
    peers: () => [...P.values()],
    onPeers: () => () => { },
    presence: async patch => {
      const o = { ...P.get(me).presence };
      for (const k in patch) if (patch[k] === null) delete o[k]; else o[k] = patch[k];
      P.set(me, { ...P.get(me), presence: o, updatedAt: Date.now() });
    }
  };
  window.claude = { use: async n => n == 'room' ? (await opened, room) : null };
  window.__net = { get role() { return role; }, get at() { return at; }, P, me };
  setTimeout(() => { const e = document.getElementById('net'); if (!role && e) e.textContent = 'Çevrimiçi bağlantı gecikti, denemeye devam ediyorum. Beklemeden de başlayabilirsin.'; }, 15000);
  if (window.Peer) start();

  // "Linki kopyala" düğmesi
  customElements.define('claude-share', class extends HTMLElement {
    connectedCallback() {
      const b = document.createElement('button'); b.type = 'button'; b.textContent = 'Arkadaşını çağır';
      b.onclick = async () => {
        const url = location.origin + location.pathname + location.search;
        try { if (navigator.share) return await navigator.share({ title: document.title, url }); } catch (e) { if (e.name == 'AbortError') return; }
        try { await navigator.clipboard.writeText(url); b.textContent = 'Link kopyalandı'; } catch { b.textContent = url; }
      };
      this.replaceChildren(b);
    }
  });
})();
