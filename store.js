// Gemeinsamer Speicher: Firebase Realtime Database über REST und EventSource, ohne Bibliothek.
// Zugang steht nur im Link hinter dem # und im Speicher des Handys, nie in diesem Repo.
const Store = {
  parseHost(s) {
    try {
      const h = new URL(/^https?:/.test(s.trim()) ? s.trim() : 'https://' + s.trim()).hostname;
      return /^[a-z0-9-]+(\.firebaseio\.com|\.[a-z0-9-]+\.firebasedatabase\.app)$/.test(h) ? h : null;
    } catch (e) { return null }
  },
  parseHash(h) {
    const [host, code, x] = String(h).replace(/^.*#/, '').split('/');
    return !x && this.parseHost(host || '') === host && /^[A-Za-z0-9]{24,64}$/.test(code || '') ? { host, code } : null;
  },
  newCode() {
    return [...crypto.getRandomValues(new Uint8Array(32))].map(b => (b % 36).toString(36)).join('');
  },
  rules(code) {
    return JSON.stringify({ rules: { wg: { [code]: { '.read': true, '.write': true } } } }, null, 2);
  },
  // Prüft den Zugang. Ergebnis: 'ok', 'regeln', 'adresse' oder 'netz'
  async check({ host, code }) {
    try {
      const r = await fetch(`https://${host}/wg/${code}.json?shallow=true`, { cache: 'no-store' });
      return r.ok ? 'ok' : r.status === 401 || r.status === 403 ? 'regeln' : 'adresse';
    } catch (e) { return navigator.onLine === false ? 'netz' : 'adresse' }
  },
  open(cfg, onState) {
    const base = `https://${cfg.host}/wg/${cfg.code}`, subs = new Set();
    let tree = {}, loaded = false, es = null, retry = 0, hidden = 0;
    const at = p => p.split('/').reduce((o, k) => o?.[k], tree);
    const put = (path, val) => {
      const k = path.split('/').filter(Boolean);
      if (!k.length) { tree = val || {}; return }
      let o = tree;
      for (const s of k.slice(0, -1)) o = o[s] = o[s] && typeof o[s] === 'object' ? o[s] : {};
      if (val === null || val === undefined) delete o[k.at(-1)]; else o[k.at(-1)] = val;
    };
    const fire = () => { if (loaded) subs.forEach(f => f()) };
    const connect = () => {
      clearTimeout(retry); es?.close();
      const me = es = new EventSource(base + '.json');
      const on = patch => e => {
        if (me !== es) return;
        const { path, data } = JSON.parse(e.data);
        if (patch) for (const [k, v] of Object.entries(data || {})) put(path + '/' + k, v); else put(path, data);
        loaded = true; onState('ok'); fire();
      };
      me.addEventListener('put', on(false));
      me.addEventListener('patch', on(true));
      me.addEventListener('cancel', () => { if (me === es) { me.close(); onState('regeln') } });
      me.onerror = async () => {
        if (me !== es || me.readyState !== 2) return;
        const s = await Store.check(cfg);
        if (me !== es) return;
        if (s !== 'ok') onState(s);
        retry = setTimeout(connect, 5000);
      };
    };
    // Handys trennen die Verbindung im Hintergrund: beim Zurückkommen neu verbinden.
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) hidden = Date.now(); else if (es.readyState === 2 || Date.now() - hidden > 15000) connect();
    });
    addEventListener('online', connect);
    connect();
    const send = async (method, p, data) => {
      let r;
      try { r = await fetch(`${base}/${p}.json?print=silent`, { method, body: data && JSON.stringify(data) }) } catch (e) { throw { code: 'netz' } }
      if (!r.ok) throw { code: r.status === 401 || r.status === 403 ? 'regeln' : 'server' };
      // Sofort anzeigen; der Stream liefert denselben Stand gleich noch einmal.
      if (method === 'PATCH') for (const [k, v] of Object.entries(data)) put(p + '/' + k, v); else put(p, data ?? null);
      fire();
    };
    const listen = f => { subs.add(f); if (loaded) f() };
    const snap = (p, d) => ({ id: p.split('/').pop(), exists: d !== undefined && d !== null, data: () => d, metadata: { fromCache: false } });
    const query = (c, key, max) => ({
      orderBy: k => query(c, k, max), limit: n => query(c, key, n),
      onSnapshot(f) {
        listen(() => {
          let l = Object.entries(at(c) || {}).filter(([, v]) => v && typeof v === 'object');
          if (key) l.sort(([, a], [, b]) => a[key] < b[key] ? 1 : a[key] > b[key] ? -1 : (b.at || 0) - (a.at || 0));
          f({ docs: l.slice(0, max || Infinity).map(([k, v]) => snap(k, v)), metadata: { fromCache: false } });
        });
      }
    });
    return {
      collection: c => query(c),
      doc: p => ({
        set: d => send('PUT', p, d), update: d => send('PATCH', p, d), delete: () => send('DELETE', p),
        onSnapshot: f => listen(() => f(snap(p, at(p))))
      })
    };
  }
};
