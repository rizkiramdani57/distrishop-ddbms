const base = 'http://localhost:3000';

(async () => {
  // 1. Seed 100 pelanggan (saldo awal masing-masing 1000 -> total 100.000)
  for (let i = 1; i <= 100; i++) {
    const r = await fetch(`${base}/customers`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        id: i,
        name: `User${i}`,
        region: i % 3 === 0 ? 'Jawa' : i % 3 === 1 ? 'Sumatera' : 'Kalimantan',
        balance: 1000,
      }),
    });
    if (!r.ok) console.log('Customer', i, await r.text());
  }

  // 2. Seed 5 produk (direplikasi ke semua shard via 2PC)
  const products = [
    { id: 1, name: 'Laptop Pro', price: 900 },
    { id: 2, name: 'Mouse Wireless', price: 150 },
    { id: 3, name: 'Mechanical Keyboard', price: 400 },
    { id: 4, name: 'Monitor 24 Inch', price: 750 },
    { id: 5, name: 'USB-C Hub', price: 200 },
  ];
  for (const p of products) {
    const r = await fetch(`${base}/products`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(p),
    });
    if (!r.ok) console.log('Product', p.id, await r.text());
  }

  console.log('Seeding selesai!');
})();
