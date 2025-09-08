import express from 'express';
import mongoose from 'mongoose';
import cors from 'cors';
import dotenv from 'dotenv';
import EventEmitter from 'events';
import { spawn } from 'child_process';
import path from 'path';
import { fileURLToPath } from 'url';

// Define __dirname for ESM before using it
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config();
// Start the Python API automatically when Node starts
const scaleDir = path.join(__dirname, '..', 'scale');
const PYTHON = process.env.PYTHON || (process.platform === 'win32' ? 'py' : 'python3');
const pyArgs = (process.platform === 'win32' && PYTHON === 'py') ? ['-3', 'server.py'] : ['server.py'];

const py = spawn(PYTHON, pyArgs, { cwd: scaleDir, stdio: 'inherit' });

py.on('exit', (code) => console.log(`[PY] exited with code ${code}`));

// Clean up on exit
process.on('exit', () => py.kill());
process.on('SIGINT', () => process.exit());
process.on('SIGTERM', () => process.exit());

// ... the rest of your index.js (express app, routes, etc.)


// Polyfill fetch for Node < 18
if (typeof fetch === 'undefined') {
  const { default: fetchPoly } = await import('node-fetch');
  global.fetch = fetchPoly;
}



/* --------------------------- App & Middleware --------------------------- */

const app = express();

const allowedOrigins = (process.env.CORS_ORIGINS || '*')
  .split(',')
  .map((s) => s.trim());

app.use(
  cors({
    origin: (origin, cb) => {
      if (!origin || allowedOrigins.includes('*') || allowedOrigins.includes(origin)) {
        cb(null, true);
      } else {
        cb(null, false);
      }
    },
    credentials: true,
  })
);
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

/* ------------------------------- Database ------------------------------ */

const MONGO_URL = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017/tea';
mongoose.set('strictQuery', true);
mongoose
  .connect(MONGO_URL, { autoIndex: true })
  .then(() => console.log('MongoDB connected'))
  .catch((e) => {
    console.error('MongoDB connection error:', e);
    process.exit(1);
  });

/* -------------------------------- Models -------------------------------- */

const LorrySchema = new mongoose.Schema(
  {
    lorryNumber: { type: String, required: true, trim: true },
    estate: { type: String, required: true, trim: true }, // Labelled "Line" in UI
    driver: {
      name: { type: String, required: true, trim: true }, // Labelled "Line Manager" in UI
      phone: { type: String, trim: true },
    },
    status: {
      type: String,
      enum: ['QUEUED', 'ACTIVE', 'DONE', 'CANCELLED'],
      default: 'QUEUED',
      index: true,
    },
    arrivedAt: { type: Date, default: Date.now },
    startedAt: { type: Date },
    completedAt: { type: Date },
    totals: {
      tags: { type: Number, default: 0 },
      grossKg: { type: Number, default: 0 },
      tareKg: { type: Number, default: 0 },
      netKg: { type: Number, default: 0 },
    },
  },
  { timestamps: true }
);

const WeighmentSchema = new mongoose.Schema(
  {
    lorryId: { type: mongoose.Schema.Types.ObjectId, ref: 'Lorry', required: true, index: true },
    tagId: { type: String, required: true, trim: true },
    grossKg: { type: Number, required: true, min: 0 },
    tareKg: { type: Number, default: 0, min: 0 },
    netKg: { type: Number, required: true, min: 0 },
    scaleId: { type: String, default: process.env.SCALE_ID || 'scale1' },
    operator: { type: String, trim: true },
    at: { type: Date, default: Date.now },
  },
  { timestamps: true }
);

// unique per lorry
WeighmentSchema.index({ lorryId: 1, tagId: 1 }, { unique: true });

const Lorry = mongoose.model('Lorry', LorrySchema);
const Weighment = mongoose.model('Weighment', WeighmentSchema);

/* ----------------------------- Util helpers ----------------------------- */

const round3 = (n) => Math.round(n * 1000) / 1000;

/* ------------------------------ Scale Bridge ---------------------------- */

class ScaleBridge extends EventEmitter {
  constructor({ scaleId, apiUrl, pollMs = 250 }) {
    super();
    this.scaleId = scaleId;
    this.apiUrl = apiUrl;
    this.pollMs = pollMs;
    this._timer = null;
    this.state = {
      connected: false,
      lastRaw: null,
      lastStable: null,
      lastUpdatedAt: 0,
      error: null,
    };
  }

  start() {
    if (this._timer) return;
    const poll = async () => {
      try {
        const res = await fetch(this.apiUrl, { timeout: 1000 }).catch((e) => {
          throw e;
        });
        if (!res || !res.ok) throw new Error(`Scale API ${res ? res.status : 'no response'}`);
        const data = await res.json();
        const prevStable = this.state.lastStable;
        this.state.connected = data.connected ?? true;
        this.state.lastRaw = data.lastRaw || null;
        this.state.lastStable = data.lastStable || null;
        this.state.lastUpdatedAt = Date.now();
        this.state.error = null;

        if (
          this.state.lastStable &&
          (!prevStable ||
            prevStable.grossKg !== this.state.lastStable.grossKg ||
            prevStable.tagId !== this.state.lastStable.tagId ||
            prevStable.at !== this.state.lastStable.at)
        ) {
          this.emit('stable', {
            scaleId: this.scaleId,
            ...this.state.lastStable,
          });
        }
      } catch (err) {
        this.state.connected = false;
        this.state.error = err.message || String(err);
      } finally {
        this._timer = setTimeout(poll, this.pollMs);
      }
    };
    poll();
  }

  stop() {
    if (this._timer) clearTimeout(this._timer);
    this._timer = null;
  }

  getSnapshot() {
    return {
      scaleId: this.scaleId,
      connected: !!this.state.connected,
      lastRaw: this.state.lastRaw,
      lastStable: this.state.lastStable,
      error: this.state.error,
      pollMs: this.pollMs,
    };
  }
}

const SCALE_ID = process.env.SCALE_ID || 'scale1';
const SCALE_API = process.env.SCALE_API || 'http://localhost:5000/last';
const scaleBridge = new ScaleBridge({ scaleId: SCALE_ID, apiUrl: SCALE_API, pollMs: 250 });
scaleBridge.start();

/* --------------------------------- Routes -------------------------------- */

// Serve the single-page UI
app.use(express.static(path.join(__dirname, '..', 'views')));
app.get('/', (_req, res) => {
  res.sendFile(path.join(__dirname, '..', 'views', 'index.html'));
});

// Healthcheck
app.get('/api/health', (_req, res) => res.json({ ok: true }));

/* Scales */

app.get('/api/scales', (_req, res) => {
  res.json([scaleBridge.getSnapshot()]);
});

app.get('/api/scales/:id/last', (req, res) => {
  const snap = scaleBridge.getSnapshot();
  if (req.params.id !== snap.scaleId) return res.status(404).json({ error: 'Scale not found' });
  res.json({ scaleId: snap.scaleId, lastStable: snap.lastStable, lastRaw: snap.lastRaw, connected: snap.connected });
});

const sseClients = new Set();
app.get('/api/scales/:id/stream', (req, res) => {
  const snap = scaleBridge.getSnapshot();
  if (req.params.id !== snap.scaleId) return res.status(404).json({ error: 'Scale not found' });

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders?.();

  const send = (event, data) => {
    res.write(`event: ${event}\n`);
    res.write(`data: ${JSON.stringify(data)}\n\n`);
  };

  // initial snapshot
  send('snapshot', snap);

  const onStable = (payload) => {
    send('stable', payload);
  };
  scaleBridge.on('stable', onStable);

  // keepalive
  const ka = setInterval(() => send('ping', { t: Date.now() }), 15000);

  // track and cleanup
  const clientRef = { res, onStable, ka };
  sseClients.add(clientRef);

  req.on('close', () => {
    clearInterval(ka);
    scaleBridge.off('stable', onStable);
    sseClients.delete(clientRef);
    try {
      res.end();
    } catch {}
  });
});

/* Lorries */

app.post('/api/lorries', async (req, res) => {
  try {
    const { lorryNumber, estate, driver } = req.body || {};
    if (!lorryNumber || !estate || !driver?.name) {
      return res.status(400).json({ error: 'lorryNumber, estate, driver.name are required' });
    }
    const lorry = await Lorry.create({
      lorryNumber: String(lorryNumber).trim(),
      estate: String(estate).trim(),
      driver: { name: String(driver.name).trim(), phone: driver.phone?.trim() },
    });
    res.status(201).json(lorry);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.get('/api/lorries', async (req, res) => {
  try {
    const { status } = req.query;
    const query = {};
    if (status) query.status = status;
    const lorries = await Lorry.find(query).sort({ createdAt: -1 }).lean();
    res.json(lorries);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.get('/api/lorries/:id', async (req, res) => {
  try {
    const lorry = await Lorry.findById(req.params.id).lean();
    if (!lorry) return res.status(404).json({ error: 'Not found' });
    res.json(lorry);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.patch('/api/lorries/:id/start', async (req, res) => {
  try {
    const lorry = await Lorry.findById(req.params.id);
    if (!lorry) return res.status(404).json({ error: 'Not found' });
    lorry.status = 'ACTIVE';
    lorry.startedAt = new Date();
    await lorry.save();
    res.json(lorry);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.patch('/api/lorries/:id/complete', async (req, res) => {
  try {
    const lorryId = req.params.id;
    const lorry = await Lorry.findById(lorryId);
    if (!lorry) return res.status(404).json({ error: 'Not found' });

    // Aggregate accurate totals
    const [agg] = await Weighment.aggregate([
      { $match: { lorryId: new mongoose.Types.ObjectId(lorryId) } },
      {
        $group: {
          _id: null,
          tags: { $sum: 1 },
          grossKg: { $sum: '$grossKg' },
          tareKg: { $sum: '$tareKg' },
          netKg: { $sum: '$netKg' },
        },
      },
    ]);

    lorry.totals = {
      tags: agg?.tags || 0,
      grossKg: round3(agg?.grossKg || 0),
      tareKg: round3(agg?.tareKg || 0),
      netKg: round3(agg?.netKg || 0),
    };
    lorry.status = 'DONE';
    lorry.completedAt = new Date();
    await lorry.save();
    res.json(lorry);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

/* Weighments */

app.get('/api/weighments', async (req, res) => {
  try {
    const { lorryId } = req.query;
    const query = {};
    if (lorryId) query.lorryId = lorryId;
    const weighments = await Weighment.find(query).sort({ createdAt: 1 }).lean();
    res.json(weighments);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.post('/api/weighments', async (req, res) => {
  try {
    const { lorryId } = req.body || {};
    if (!lorryId) return res.status(400).json({ error: 'lorryId is required' });

    const lorry = await Lorry.findById(lorryId);
    if (!lorry) return res.status(404).json({ error: 'Lorry not found' });
    if (lorry.status !== 'ACTIVE') return res.status(400).json({ error: 'Lorry is not ACTIVE' });

    // pull data (gross + tagId) from scale if missing
    const bodyGross = req.body.grossKg != null ? Number(req.body.grossKg) : null;
    const tareKg = req.body.tareKg != null ? Math.max(0, Number(req.body.tareKg)) : 0;
    const operator = req.body.operator?.trim();
    const scaleId = req.body.scaleId || SCALE_ID;

    let grossKg = bodyGross;
    let tagId = req.body.tagId?.trim();

    // Always auto-fill tagId from Python, per spec
    const snap = scaleBridge.getSnapshot();
    const lastStable = snap.lastStable;
    if (!lastStable) return res.status(400).json({ error: 'No stable reading from scale' });

    if (!tagId) tagId = String(lastStable.tagId || '').trim();
    if (!tagId) return res.status(400).json({ error: 'Missing tagId from scale' });

    if (grossKg == null) {
      grossKg = Number(lastStable.grossKg);
    }

    if (!Number.isFinite(grossKg) || grossKg < 0) {
      return res.status(400).json({ error: 'Invalid grossKg' });
    }

    const netKg = round3(Math.max(0, grossKg - tareKg));

    const weighment = new Weighment({
      lorryId,
      tagId,
      grossKg: round3(grossKg),
      tareKg: round3(tareKg),
      netKg,
      operator,
      scaleId,
      at: new Date(lastStable.at || Date.now()),
    });

    await weighment.save();

    // Update lorry totals
    await Lorry.updateOne(
      { _id: lorryId },
      {
        $inc: {
          'totals.tags': 1,
          'totals.grossKg': weighment.grossKg,
          'totals.tareKg': weighment.tareKg,
          'totals.netKg': weighment.netKg,
        },
      }
    );

    res.status(201).json(weighment);
  } catch (e) {
    if (e?.code === 11000) {
      return res.status(409).json({ error: 'Duplicate tagId for this lorry' });
    }
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.put('/api/weighments/:id', async (req, res) => {
  try {
    const w = await Weighment.findById(req.params.id);
    if (!w) return res.status(404).json({ error: 'Not found' });

    const lorry = await Lorry.findById(w.lorryId);
    if (!lorry) return res.status(404).json({ error: 'Lorry not found' });
    if (lorry.status !== 'ACTIVE') return res.status(400).json({ error: 'Lorry is not ACTIVE' });

    const prev = { grossKg: w.grossKg, tareKg: w.tareKg, netKg: w.netKg };

    if (req.body.grossKg != null) w.grossKg = round3(Math.max(0, Number(req.body.grossKg)));
    if (req.body.tareKg != null) w.tareKg = round3(Math.max(0, Number(req.body.tareKg)));
    if (req.body.operator != null) w.operator = String(req.body.operator).trim();

    w.netKg = round3(Math.max(0, w.grossKg - w.tareKg));
    await w.save();

    // Adjust totals by difference
    await Lorry.updateOne(
      { _id: w.lorryId },
      {
        $inc: {
          'totals.grossKg': round3(w.grossKg - prev.grossKg),
          'totals.tareKg': round3(w.tareKg - prev.tareKg),
          'totals.netKg': round3(w.netKg - prev.netKg),
        },
      }
    );

    res.json(w);
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

app.delete('/api/weighments/:id', async (req, res) => {
  try {
    const w = await Weighment.findById(req.params.id);
    if (!w) return res.status(404).json({ error: 'Not found' });

    const lorry = await Lorry.findById(w.lorryId);
    if (!lorry) return res.status(404).json({ error: 'Lorry not found' });
    if (lorry.status !== 'ACTIVE') return res.status(400).json({ error: 'Lorry is not ACTIVE' });

    await w.deleteOne();

    await Lorry.updateOne(
      { _id: w.lorryId },
      {
        $inc: {
          'totals.tags': -1,
          'totals.grossKg': -w.grossKg,
          'totals.tareKg': -w.tareKg,
          'totals.netKg': -w.netKg,
        },
      }
    );

    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: e.message || String(e) });
  }
});

/* ------------------------------- Start up ------------------------------- */

const PORT = process.env.PORT || 4000;
app.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
  console.log(`Serving UI from ${path.join(__dirname, '..', 'views')}`);
});