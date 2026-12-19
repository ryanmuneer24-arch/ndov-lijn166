const zmq = require('zeromq');
const http = require('http');

const ZMQ_ENDPOINT = process.env.NDOV_ZMQ_URL || 'tcp://pubsub.ndovloket.nl:7658';
const TOPIC = process.env.NDOV_TOPIC || '/GOVI/KV78TURBO';
const TARGET_LINE = '166';

// Bewaar alleen de laatste actuele ritten per richting (lichtgewicht voor 1 GB RAM)
const departures = {
  direction1: [],
  direction2: [],
  updatedAt: null
};

function normalizeDirection(rawDir) {
  if (rawDir === '1' || rawDir === 1 || String(rawDir).toUpperCase() === 'OUTBOUND') return 'direction1';
  if (rawDir === '2' || rawDir === 2 || String(rawDir).toUpperCase() === 'INBOUND') return 'direction2';
  return 'direction1';
}

function handleMessage(rawText) {
  // Pas de parsing aan op het exacte GOVI/KV78Turbo-formaat dat jouw feed levert
  let data;
  try {
    data = JSON.parse(rawText);
  } catch {
    return;
  }

  const items = Array.isArray(data) ? data : [data];
  for (const item of items) {
    const line = String(item.line || item.LinePublicNumber || item.lijn || '');
    if (line !== TARGET_LINE) continue;

    const bucket = normalizeDirection(item.direction ?? item.Direction ?? item.richting);
    const entry = {
      stop: item.stop || item.UserStopCode || '',
      destination: item.destination || item.DestinationName50 || '',
      expectedDeparture: item.expectedDeparture || item.ExpectedDepartureTime || null,
      line: TARGET_LINE
    };

    const list = departures[bucket];
    list.unshift(entry);
    if (list.length > 30) list.length = 30;
    departures.updatedAt = new Date().toISOString();
  }
}

async function startCollector() {
  const sock = new zmq.Subscriber();
  sock.connect(ZMQ_ENDPOINT);
  sock.subscribe(TOPIC);

  for await (const [, msg] of sock) {
    handleMessage(msg.toString('utf8'));
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');

  if (req.url === '/lijn166.json') {
    res.end(JSON.stringify(departures));
    return;
  }

  res.statusCode = 404;
  res.end(JSON.stringify({ error: 'Not found' }));
});

server.listen(3000, '0.0.0.0', () => {
  console.log('JSON endpoint actief op poort 3000');
});

startCollector().catch((err) => {
  console.error('ZMQ fout:', err);
  process.exit(1);
});
