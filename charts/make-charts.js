// Generates the SVG charts of REPORT.md from the raw files in ../results (no dependency: plain Node.js)
const fs = require('fs'); // File access
const path = require('path'); // Path helper
const res = path.join(__dirname, '..', 'results'); // Folder with the raw measurements
const W = 640, H = 360, M = { l: 60, r: 20, t: 40, b: 50 }; // Canvas size and margins

// Builds one SVG line/bar chart. series = [{name, color, points:[[x,y],...]}], kind = 'line' | 'bar'
function chart(title, xLabel, yLabel, series, kind) {
  const xs = series.flatMap(s => s.points.map(p => p[0])); // All x values
  const ys = series.flatMap(s => s.points.map(p => p[1])); // All y values
  const xMin = Math.min(...xs), xMax = Math.max(...xs), yMax = Math.max(...ys) * 1.08 || 1; // Axis ranges
  const sx = x => M.l + (x - xMin) / ((xMax - xMin) || 1) * (W - M.l - M.r); // x to pixels
  const sy = y => H - M.b - y / yMax * (H - M.t - M.b); // y to pixels
  let o = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" font-family="Segoe UI,Arial,sans-serif" font-size="12">`;
  o += `<rect width="${W}" height="${H}" fill="white"/><text x="${W / 2}" y="22" text-anchor="middle" font-size="15" font-weight="bold">${title}</text>`;
  for (let i = 0; i <= 5; i++) { // Horizontal grid + y labels
    const v = yMax * i / 5, y = sy(v);
    o += `<line x1="${M.l}" x2="${W - M.r}" y1="${y}" y2="${y}" stroke="#ddd"/><text x="${M.l - 6}" y="${y + 4}" text-anchor="end">${Math.round(v)}</text>`;
  }
  for (let i = 0; i <= 5; i++) { // x labels
    const v = xMin + (xMax - xMin) * i / 5;
    o += `<text x="${sx(v)}" y="${H - M.b + 16}" text-anchor="middle">${Math.round(v * 10) / 10}</text>`;
  }
  o += `<line x1="${M.l}" x2="${M.l}" y1="${M.t}" y2="${H - M.b}" stroke="#333"/><line x1="${M.l}" x2="${W - M.r}" y1="${H - M.b}" y2="${H - M.b}" stroke="#333"/>`;
  o += `<text x="${W / 2}" y="${H - 10}" text-anchor="middle">${xLabel}</text>`;
  o += `<text transform="translate(14 ${H / 2}) rotate(-90)" text-anchor="middle">${yLabel}</text>`;
  series.forEach((s, k) => {
    if (kind === 'bar') { // Bars side by side
      const bw = (W - M.l - M.r) / (xMax - xMin + 1) / series.length * 0.8;
      s.points.forEach(p => { o += `<rect x="${sx(p[0]) + k * bw - bw * series.length / 2}" y="${sy(p[1])}" width="${bw}" height="${H - M.b - sy(p[1])}" fill="${s.color}" opacity="0.8"/>`; });
    } else { // Polyline with dots
      o += `<polyline fill="none" stroke="${s.color}" stroke-width="2.5" points="${s.points.map(p => sx(p[0]) + ',' + sy(p[1])).join(' ')}"/>`;
      s.points.forEach(p => { o += `<circle cx="${sx(p[0])}" cy="${sy(p[1])}" r="3" fill="${s.color}"/>`; });
    }
    o += `<rect x="${W - 190}" y="${M.t + 4 + k * 18}" width="12" height="12" fill="${s.color}"/><text x="${W - 172}" y="${M.t + 14 + k * 18}">${s.name}</text>`; // Legend
  });
  return o + '</svg>';
}
const read = f => fs.readFileSync(path.join(res, f), 'utf8').split(/\r?\n/); // Read a result file as lines
const num = s => parseFloat(s.replace(',', '.')); // Accept the French decimal comma written by the JVM

// 1. Backpressure: latency of the consumed item over time (unbounded buffer)
const lat = read('backpressure.txt').filter(l => /^\d+,\d+$/.test(l)).map(l => l.split(',').map(num)).map(p => [p[0] / 1000, p[1] / 1000]);
fs.writeFileSync(path.join(__dirname, 'backpressure-latency.svg'), chart('Exercise A - latency grows with an unbounded buffer', 'time (s)', 'latency of the consumed item (s)', [{ name: 'measured', color: '#c0392b', points: lat }], 'line'));

// 2. Retry histogram: attempts per 100 ms window, with and without jitter
const lines = read('retry-lab.txt'); const hist = {}; let cur = null;
for (const l of lines) { // Split the file by section
  const m = l.match(/jitter=([\d.]+)/); if (m) { cur = m[1]; hist[cur] = []; continue; }
  if (cur && /^\d+,\d+$/.test(l)) hist[cur].push(l.split(',').map(num)); else if (cur && l.trim() === '') cur = null;
}
fs.writeFileSync(path.join(__dirname, 'retry-histogram.svg'), chart('Exercise B - attempts per 100 ms window', '100 ms window index', 'downstream attempts', [{ name: 'jitter = 0', color: '#c0392b', points: hist['0.0'] || [] }, { name: 'jitter = 1', color: '#2980b9', points: hist['1.0'] || [] }], 'bar'));

// 3. Leaks: heap before and after the fixes
const heap = f => read(f).filter(l => /^\d+,\d+$/.test(l)).map(l => l.split(',').map(num));
fs.writeFileSync(path.join(__dirname, 'leaks-heap.svg'), chart('Exercise D - used heap, before and after the fixes', 'time (s)', 'used heap (MB)', [{ name: 'leaky (OOM in 4th s)', color: '#c0392b', points: heap('leaks-before.txt') }, { name: 'fixed', color: '#27ae60', points: heap('leaks-after.txt') }], 'line'));

// 4. Load test: p99 per phase (file given as argument, default load-test-v2.txt)
const lt = process.argv[2] || 'load-test-v2.txt';
if (fs.existsSync(path.join(res, lt))) {
  const rows = read(lt).filter(l => /^\| \d /.test(l)).map(l => l.split('|').map(s => s.trim()));
  if (rows.length) fs.writeFileSync(path.join(__dirname, 'load-test-p99.svg'), chart('Exercise C - p99 latency per phase (deadline = 3000 ms)', 'phase (1 healthy, 2 fraud slow, 3 card 70% fail, 4 card down)', 'p99 (ms)', [{ name: 'p99', color: '#8e44ad', points: rows.map((r, i) => [i + 1, num(r[4])]) }], 'bar'));
}
console.log('charts written to', __dirname);
