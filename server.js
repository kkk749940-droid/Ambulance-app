// Ambulance dispatch server — zero dependencies. Run: node server.js
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const DRIVER_TOKEN = process.env.DRIVER_TOKEN || 'dev-driver-token';
const SIMULATE = process.env.SIMULATE !== '0';           // simulated drivers move automatically
const SIM_SPEED_MPS = Number(process.env.SIM_SPEED_MPS || 250); // sped-up demo speed

const TYPES = {
  als:        { name: 'รถพยาบาลฉุกเฉิน (ALS)',      base: 1500, perKm: 40 },
  bed:        { name: 'รถรับส่งผู้ป่วยทั่วไป',        base: 700,  perKm: 25 },
  wheelchair: { name: 'รถรับส่งผู้ป่วยนั่งวีลแชร์',   base: 450,  perKm: 18 },
};
const HOSPITALS = {
  sirirat: { id: 'sirirat', name: 'ศิริราช',      lat: 13.7589, lng: 100.4852 },
  chula:   { id: 'chula',   name: 'จุฬาลงกรณ์',   lat: 13.7347, lng: 100.5348 },
  rama:    { id: 'rama',    name: 'รามาธิบดี',    lat: 13.7658, lng: 100.5260 },
};

// ---------- in-memory store (swap for a DB in production) ----------
const drivers = new Map(), rides = new Map(), streams = new Map();
[
  ['d1', 'สมศักดิ์ ใจดี',   'กท 1234', 'als',        13.745, 100.505],
  ['d2', 'ประวิทย์ มั่นคง', 'ขข 5678', 'bed',        13.752, 100.520],
  ['d3', 'วิชัย รักษา',     'พพ 9012', 'wheelchair', 13.740, 100.495],
  ['d4', 'อนันต์ ช่วยชีวิต', 'ฮฮ 3456', 'als',        13.760, 100.540],
].forEach(([id, name, plate, type, lat, lng]) =>
  drivers.set(id, { id, name, plate, type, lat, lng, status: 'available', rideId: null, sim: true }));

// ---------- helpers ----------
const rad = d => d * Math.PI / 180;
function distKm(a, b) {
  const R = 6371, dLat = rad(b.lat - a.lat), dLng = rad(b.lng - a.lng);
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(rad(a.lat)) * Math.cos(rad(b.lat)) * Math.sin(dLng / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(h));
}
const etaMin = km => Math.max(1, Math.ceil(km / 40 * 60)); // assume 40 km/h
const calcFare = (type, km) => Math.round((TYPES[type].base + TYPES[type].perKm * km) / 10) * 10;
const pub = d => d && ({ id: d.id, name: d.name, plate: d.plate, type: d.type, lat: d.lat, lng: d.lng });

function send(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((ok, fail) => {
    let s = '';
    req.on('data', c => { s += c; if (s.length > 1e6) { req.destroy(); fail(new Error('too large')); } });
    req.on('end', () => { try { ok(s ? JSON.parse(s) : {}); } catch { fail(new Error('invalid JSON')); } });
  });
}
const isDriver = req => req.headers['x-driver-token'] === DRIVER_TOKEN;

function snapshot(ride) {
  const d = ride.driverId ? drivers.get(ride.driverId) : null;
  let eta = null;
  if (d) {
    const target = ride.status === 'picked_up' ? HOSPITALS[ride.hospitalId] : ride.pickup;
    eta = etaMin(distKm(d, target));
  }
  return { ...ride, driver: pub(d), etaMin: eta, hospital: HOSPITALS[ride.hospitalId] };
}
function emit(ride, event = 'update') {
  const set = streams.get(ride.id);
  if (!set) return;
  const msg = `event: ${event}\ndata: ${JSON.stringify(snapshot(ride))}\n\n`;
  for (const res of set) res.write(msg);
}
function setStatus(ride, status) {
  ride.status = status; ride.updatedAt = Date.now();
  ride.timeline.push({ status, at: ride.updatedAt });
  emit(ride);
}

// ---------- dispatch ----------
function dispatch(ride, attempt = 0) {
  if (ride.status !== 'searching') return;
  const cands = [...drivers.values()].filter(d => d.status === 'available' && d.type === ride.type)
    .sort((a, b) => distKm(a, ride.pickup) - distKm(b, ride.pickup));
  if (cands.length) {
    const d = cands[0];
    d.status = 'busy'; d.rideId = ride.id; ride.driverId = d.id;
    return setStatus(ride, 'assigned');
  }
  if (attempt >= 20) return setStatus(ride, 'no_driver'); // ~60s
  setTimeout(() => dispatch(ride, attempt + 1), 3000);
}
function releaseDriver(ride) {
  const d = drivers.get(ride.driverId);
  if (d) { d.status = 'available'; d.rideId = null; }
}

// ---------- simulator ----------
function stepToward(d, t, meters) {
  const km = distKm(d, t);
  if (km * 1000 <= meters) { d.lat = t.lat; d.lng = t.lng; return true; }
  const f = meters / (km * 1000);
  d.lat += (t.lat - d.lat) * f; d.lng += (t.lng - d.lng) * f;
  return false;
}
if (SIMULATE) setInterval(() => {
  for (const d of drivers.values()) {
    if (!d.sim || !d.rideId) continue;
    const ride = rides.get(d.rideId);
    if (!ride) continue;
    if (ride.status === 'assigned') {
      if (stepToward(d, ride.pickup, SIM_SPEED_MPS)) setStatus(ride, 'picked_up'); else emit(ride, 'location');
    } else if (ride.status === 'picked_up') {
      if (stepToward(d, HOSPITALS[ride.hospitalId], SIM_SPEED_MPS)) { setStatus(ride, 'completed'); releaseDriver(ride); }
      else emit(ride, 'location');
    }
  }
}, 1000);

// ---------- routes ----------
async function handle(req, res) {
  const url = new URL(req.url, 'http://x'), p = url.pathname, m = req.method;
  if (m === 'OPTIONS') {
    res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type, x-driver-token', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS' });
    return res.end();
  }
  let x;
  if (p === '/api/meta' && m === 'GET') return send(res, 200, { types: TYPES, hospitals: Object.values(HOSPITALS) });
  if (p === '/api/drivers' && m === 'GET') return send(res, 200, [...drivers.values()].filter(d => d.status === 'available').map(pub));

  if (p === '/api/rides' && m === 'POST') {
    const b = await readBody(req);
    const h = HOSPITALS[b.hospitalId];
    if (!TYPES[b.type] || !h || !b.pickup || typeof b.pickup.lat !== 'number' || typeof b.pickup.lng !== 'number')
      return send(res, 400, { error: 'ต้องระบุ type, hospitalId, pickup{lat,lng}' });
    const km = distKm(b.pickup, h);
    const ride = {
      id: crypto.randomUUID(), status: 'searching', type: b.type, hospitalId: h.id,
      pickup: { lat: b.pickup.lat, lng: b.pickup.lng, text: String(b.pickup.text || '').slice(0, 200) },
      patient: { name: String(b.patientName || '').slice(0, 100), phone: String(b.phone || '').slice(0, 20) },
      distanceKm: +km.toFixed(1), fare: calcFare(b.type, km), driverId: null,
      createdAt: Date.now(), updatedAt: Date.now(), timeline: [{ status: 'searching', at: Date.now() }],
    };
    rides.set(ride.id, ride);
    setImmediate(() => dispatch(ride));
    return send(res, 201, snapshot(ride));
  }

  if ((x = p.match(/^\/api\/rides\/([\w-]+)(\/\w+)?$/))) {
    const ride = rides.get(x[1]);
    if (!ride) return send(res, 404, { error: 'ไม่พบรายการ' });
    const sub = x[2];

    if (!sub && m === 'GET') return send(res, 200, snapshot(ride));

    if (sub === '/stream' && m === 'GET') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'Access-Control-Allow-Origin': '*' });
      res.write(`event: update\ndata: ${JSON.stringify(snapshot(ride))}\n\n`);
      if (!streams.has(ride.id)) streams.set(ride.id, new Set());
      streams.get(ride.id).add(res);
      const hb = setInterval(() => res.write(': ping\n\n'), 20000);
      req.on('close', () => { clearInterval(hb); streams.get(ride.id)?.delete(res); });
      return;
    }

    if (sub === '/cancel' && m === 'POST') {
      if (!['searching', 'assigned'].includes(ride.status)) return send(res, 409, { error: 'ยกเลิกไม่ได้ในสถานะนี้' });
      releaseDriver(ride); setStatus(ride, 'cancelled');
      return send(res, 200, snapshot(ride));
    }

    if (sub === '/status' && m === 'POST') { // driver app: picked_up | completed
      if (!isDriver(req)) return send(res, 401, { error: 'unauthorized' });
      const { status } = await readBody(req);
      const ok = (status === 'picked_up' && ride.status === 'assigned') || (status === 'completed' && ride.status === 'picked_up');
      if (!ok) return send(res, 409, { error: 'เปลี่ยนสถานะไม่ถูกต้อง' });
      setStatus(ride, status);
      if (status === 'completed') releaseDriver(ride);
      return send(res, 200, snapshot(ride));
    }
  }

  if ((x = p.match(/^\/api\/drivers\/([\w-]+)\/location$/)) && m === 'POST') { // real driver app GPS
    if (!isDriver(req)) return send(res, 401, { error: 'unauthorized' });
    const d = drivers.get(x[1]);
    if (!d) return send(res, 404, { error: 'ไม่พบคนขับ' });
    const { lat, lng } = await readBody(req);
    if (typeof lat !== 'number' || typeof lng !== 'number') return send(res, 400, { error: 'lat,lng' });
    d.lat = lat; d.lng = lng; d.sim = false;
    const ride = d.rideId && rides.get(d.rideId);
    if (ride) emit(ride, 'location');
    return send(res, 200, { ok: true });
  }

  // static files (./public)
  if (m === 'GET') {
    const f = path.join(__dirname, 'public', p === '/' ? 'index.html' : p);
    if (f.startsWith(path.join(__dirname, 'public')) && fs.existsSync(f) && fs.statSync(f).isFile()) {
      const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };
      res.writeHead(200, { 'Content-Type': types[path.extname(f)] || 'application/octet-stream' });
      return fs.createReadStream(f).pipe(res);
    }
  }
  send(res, 404, { error: 'not found' });
}

http.createServer((req, res) => handle(req, res).catch(e => send(res, 400, { error: e.message })))
  .listen(PORT, () => console.log(`🚑 Ambulance server on http://localhost:${PORT}  (simulate=${SIMULATE})`));
