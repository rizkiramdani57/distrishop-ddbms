const express = require('express');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { Pool } = require('pg');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Konfigurasi jumlah shard aktif (1, 2, atau 3) untuk kebutuhan benchmark
const SHARD_COUNT = Math.min(3, Math.max(1, Number(process.env.SHARD_COUNT || 3)));
const COMMIT_DELAY = Number(process.env.COMMIT_DELAY || 0);
const WAL_FILE = path.join(__dirname, 'coordinator.log');

const ALL_PORTS = [5433, 5434, 5435];
const shards = ALL_PORTS.slice(0, SHARD_COUNT).map(
  (port) =>
    new Pool({
      host: 'localhost',
      port,
      user: 'postgres',
      password: 'secret',
      database: 'shop',
      connectionTimeoutMillis: 2000,
      idleTimeoutMillis: 10000,
      max: 20,
    })
);

function logWAL(entry) {
  fs.appendFileSync(WAL_FILE, JSON.stringify({ ts: new Date().toISOString(), ...entry }) + '\n');
}

// Hash Sharding (MD5 32-bit mod N)
function getShardIndex(key) {
  const hash = crypto.createHash('md5').update(String(key)).digest('hex').slice(0, 8);
  return parseInt(hash, 16) % shards.length;
}

const asyncHandler = (fn) => (req, res) =>
  Promise.resolve(fn(req, res)).catch((err) => {
    console.error(err.message);
    res.status(err.status || 500).json({ error: err.message });
  });

/**
 * Protokol Two-Phase Commit (2PC) generik
 * tasks: Array<{ shardIdx: number, run: async (client) => any }>
 */
async function execute2PC(tasks, label) {
  const txId = `${label}_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
  const participants = [];
  const prepared = [];

  logWAL({ txId, phase: 'START', shards: tasks.map((t) => t.shardIdx) });

  try {
    // --- FASE 1: PREPARE ---
    for (const task of tasks) {
      const client = await shards[task.shardIdx].connect();
      const gid = `${txId}_s${task.shardIdx}`;
      participants.push({ shardIdx: task.shardIdx, client, gid, isPrepared: false });

      await client.query('BEGIN');
      await task.run(client);
      await client.query(`PREPARE TRANSACTION '${gid}'`);
      participants[participants.length - 1].isPrepared = true;
      prepared.push({ shardIdx: task.shardIdx, gid });
    }

    logWAL({ txId, phase: 'COMMIT_DECISION', prepared });

    // Simulasi crash koordinator (in-doubt transaction)
    if (COMMIT_DELAY > 0) {
      await new Promise((r) => setTimeout(r, COMMIT_DELAY));
    }

    // --- FASE 2: COMMIT PREPARED ---
    for (const p of prepared) {
      await shards[p.shardIdx].query(`COMMIT PREPARED '${p.gid}'`);
    }

    logWAL({ txId, phase: 'COMMITTED' });
    return { txId, status: 'COMMITTED', shards: prepared.map((p) => p.shardIdx) };
  } catch (err) {
    logWAL({ txId, phase: 'ABORT_DECISION', reason: err.message, prepared });

    // --- FASE 2 (GAGAL): ROLLBACK ---
    for (const p of participants) {
      try {
        if (p.isPrepared) {
          await shards[p.shardIdx].query(`ROLLBACK PREPARED '${p.gid}'`);
        } else {
          await p.client.query('ROLLBACK');
        }
      } catch (rbErr) {
        console.error(`Gagal rollback shard ${p.shardIdx}:`, rbErr.message);
      }
    }
    logWAL({ txId, phase: 'ABORTED' });
    throw err;
  } finally {
    for (const p of participants) {
      p.client.release();
    }
  }
}

// =========================================================
// 1. SINGLE-SHARD QUERIES (Menggunakan Shard Key)
// =========================================================

// Tambah pelanggan + akun saldo awal (1 shard lokal)
app.post('/customers', asyncHandler(async (req, res) => {
  const { id, name, region, balance = 1000 } = req.body;
  const idx = getShardIndex(id);
  const client = await shards[idx].connect();
  try {
    await client.query('BEGIN');
    await client.query(
      'INSERT INTO customers (id, name, region) VALUES ($1, $2, $3)',
      [id, name, region]
    );
    await client.query(
      'INSERT INTO accounts (customer_id, balance) VALUES ($1, $2)',
      [id, balance]
    );
    await client.query('COMMIT');
    res.status(201).json({ id, name, region, balance, shard: idx });
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}));

// Ambil 1 pelanggan beserta saldonya (Single-Shard + Local JOIN)
app.get('/customers/:id', asyncHandler(async (req, res) => {
  const id = Number(req.params.id);
  const idx = getShardIndex(id);
  const { rows } = await shards[idx].query(
    `SELECT c.id, c.name, c.region, a.balance
     FROM customers c
     JOIN accounts a ON a.customer_id = c.id
     WHERE c.id = $1`,
    [id]
  );
  if (!rows.length) return res.status(404).json({ error: 'Customer tidak ditemukan' });
  res.json({ ...rows[0], shard: idx });
}));

// Buat pesanan (Single-Shard: cek saldo, kurangi saldo, catat order, local JOIN products)
app.post('/orders', asyncHandler(async (req, res) => {
  const { customer_id, product_id, qty } = req.body;
  const idx = getShardIndex(customer_id);
  const client = await shards[idx].connect();
  try {
    await client.query('BEGIN');
    const prod = await client.query('SELECT name, price FROM products WHERE id = $1', [product_id]);
    if (!prod.rows.length) throw Object.assign(new Error('Produk tidak ditemukan'), { status: 404 });

    const totalCost = Number(prod.rows[0].price) * Number(qty);
    const debit = await client.query(
      'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 AND balance >= $1 RETURNING balance',
      [totalCost, customer_id]
    );
    if (!debit.rows.length) throw Object.assign(new Error('Saldo tidak mencukupi'), { status: 400 });

    const ord = await client.query(
      'INSERT INTO orders (customer_id, product_id, qty) VALUES ($1, $2, $3) RETURNING id, created_at',
      [customer_id, product_id, qty]
    );
    await client.query('COMMIT');
    res.status(201).json({
      order_id: ord.rows[0].id,
      customer_id,
      product: prod.rows[0].name,
      qty,
      total_cost: totalCost,
      remaining_balance: Number(debit.rows[0].balance),
      shard: idx,
    });
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}));

// =========================================================
// 2. SCATTER-GATHER & AGREGASI LINTAS SHARD
// =========================================================

// Scatter-Gather: Ambil semua pelanggan dari seluruh shard
app.get('/customers', asyncHandler(async (req, res) => {
  const results = await Promise.all(
    shards.map((db, idx) =>
      db.query(
        `SELECT c.id, c.name, c.region, a.balance
         FROM customers c JOIN accounts a ON a.customer_id = c.id`
      ).then((r) => r.rows.map((row) => ({ ...row, shard: idx })))
    )
  );
  const merged = results.flat().sort((a, b) => a.id - b.id);
  res.json(merged);
}));

// Agregasi Map-Reduce: Total saldo dan rata-rata lintas shard
app.get('/total-balance', asyncHandler(async (req, res) => {
  // Fase MAP (eksekusi agregasi lokal di tiap shard)
  const parts = await Promise.all(
    shards.map((db, idx) =>
      db.query('SELECT COUNT(*)::int AS cnt, COALESCE(SUM(balance), 0)::float AS sum FROM accounts')
        .then((r) => ({ shard: idx, count: r.rows[0].cnt, sum: r.rows[0].sum }))
    )
  );
  // Fase REDUCE (gabung hasil di koordinator)
  const total_balance = parts.reduce((acc, p) => acc + p.sum, 0);
  const total_accounts = parts.reduce((acc, p) => acc + p.count, 0);
  res.json({
    active_shards: shards.length,
    total_accounts,
    total_balance,
    average_balance: total_accounts ? Number((total_balance / total_accounts).toFixed(2)) : 0,
    per_shard: parts,
  });
}));

// Statistik distribusi data per shard
app.get('/stats', asyncHandler(async (req, res) => {
  const counts = await Promise.all(
    shards.map((db, idx) =>
      db.query('SELECT COUNT(*)::int AS customers FROM customers')
        .then((r) => ({ shard: idx, port: ALL_PORTS[idx], customers: r.rows[0].customers }))
    )
  );
  res.json({ active_shards: shards.length, distribution: counts });
}));

// =========================================================
// 3. REPLIKASI TABEL REFERENSI (FAILOVER READ & 2PC WRITE)
// =========================================================

// Baca produk dengan random load-balancing + automatic failover (AP)
app.get('/products', asyncHandler(async (req, res) => {
  const order = [...shards.keys()].sort(() => Math.random() - 0.5);
  for (const idx of order) {
    try {
      const { rows } = await shards[idx].query('SELECT * FROM products ORDER BY id');
      res.setHeader('X-Served-By-Shard', String(idx));
      return res.json(rows);
    } catch (_) {
      // Coba replika berikutnya jika shard terpilih mati
    }
  }
  throw Object.assign(new Error('Semua replika tidak tersedia'), { status: 503 });
}));

// Tulis produk ke seluruh shard secara atomik via 2PC (CP)
app.post('/products', asyncHandler(async (req, res) => {
  const { id, name, price } = req.body;
  const tasks = shards.map((_, idx) => ({
    shardIdx: idx,
    run: (client) =>
      client.query('INSERT INTO products (id, name, price) VALUES ($1, $2, $3)', [id, name, price]),
  }));
  const result = await execute2PC(tasks, 'prod');
  res.status(201).json({ id, name, price, ...result });
}));

// =========================================================
// 4. TRANSAKSI LINTAS SHARD (2PC TRANSFER) & RECOVERY
// =========================================================

app.post('/transfer', asyncHandler(async (req, res) => {
  const { from, to, amount } = req.body;
  const amt = Number(amount);
  if (!from || !to || from === to || amt <= 0) {
    throw Object.assign(new Error('Parameter transfer tidak valid'), { status: 400 });
  }

  const fromIdx = getShardIndex(from);
  const toIdx = getShardIndex(to);

  // Jika berada di shard yang sama -> transaksi ACID lokal
  if (fromIdx === toIdx) {
    const client = await shards[fromIdx].connect();
    try {
      await client.query('BEGIN');
      const deb = await client.query(
        'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 AND balance >= $1 RETURNING balance',
        [amt, from]
      );
      if (!deb.rows.length) throw Object.assign(new Error('Saldo pengirim tidak cukup'), { status: 400 });

      const cred = await client.query(
        'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
        [amt, to]
      );
      if (!cred.rows.length) throw Object.assign(new Error('Akun penerima tidak ditemukan'), { status: 404 });

      await client.query('COMMIT');
      return res.json({ mode: 'LOCAL_TX', shard: fromIdx, from, to, amount: amt });
    } catch (e) {
      await client.query('ROLLBACK');
      throw e;
    } finally {
      client.release();
    }
  }

  // Jika lintas shard -> Two-Phase Commit (2PC)
  const result = await execute2PC(
    [
      {
        shardIdx: fromIdx,
        run: async (client) => {
          const r = await client.query(
            'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 AND balance >= $1 RETURNING balance',
            [amt, from]
          );
          if (!r.rows.length) throw Object.assign(new Error('Saldo pengirim tidak cukup'), { status: 400 });
        },
      },
      {
        shardIdx: toIdx,
        run: async (client) => {
          const r = await client.query(
            'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
            [amt, to]
          );
          if (!r.rows.length) throw Object.assign(new Error('Akun penerima tidak ditemukan'), { status: 404 });
        },
      },
    ],
    'xfer'
  );

  res.json({ mode: '2PC', from, to, amount: amt, fromShard: fromIdx, toShard: toIdx, ...result });
}));

// Cek transaksi in-doubt (pg_prepared_xacts) di semua shard
app.get('/admin/prepared', asyncHandler(async (req, res) => {
  const list = await Promise.all(
    shards.map((db, idx) =>
      db.query('SELECT gid, prepared FROM pg_prepared_xacts')
        .then((r) => ({ shard: idx, xacts: r.rows }))
        .catch((e) => ({ shard: idx, error: e.message }))
    )
  );
  res.json(list);
}));

// Pemulihan otomatis transaksi in-doubt (COMMIT atau ROLLBACK seragam)
app.post('/admin/recover', asyncHandler(async (req, res) => {
  const action = req.body.action === 'COMMIT' ? 'COMMIT PREPARED' : 'ROLLBACK PREPARED';
  const recovered = [];
  for (let idx = 0; idx < shards.length; idx++) {
    const { rows } = await shards[idx].query('SELECT gid FROM pg_prepared_xacts');
    for (const row of rows) {
      await shards[idx].query(`${action} '${row.gid}'`);
      recovered.push({ shard: idx, gid: row.gid, action });
    }
  }
  res.json({ recovered });
}));

const PORT = Number(process.env.PORT || 3000);
app.listen(PORT, () => {
  console.log(`DistriShop DDBMS berjalan di http://localhost:${PORT} (${SHARD_COUNT} shard aktif)`);
});
