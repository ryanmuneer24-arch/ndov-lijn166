const zmq = require('zeromq');
const http = require('http');
const zlib = require('zlib');

const ZMQ_ENDPOINT = process.env.NDOV_ZMQ_URL || 'tcp://pubsub.ndovloket.nl:7658';
const TOPIC = process.env.NDOV_TOPIC || '/GOVI/KV78TURBO';
const TARGET_LINES = (process.env.TARGET_LINES || '166')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

const departures = {
  direction1: [],
  direction2: [],
  updatedAt: null,
};

let stats = {
  messagesReceived: 0,
  gzipDecoded: 0,
  parseErrors: 0,
  lastTopic: null,
  lastError: null,
};

function decodePayload(buf) {
  if (!Buffer.isBuffer(buf)) buf = Buffer.from(buf);
  const isGzip = buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b;
  if (isGzip) {
    stats.gzipDecoded += 1;
    return zlib.gunzipSync(buf).toString('utf8');
  }
  return buf.toString('utf8');
}

function normalizeDirection(rawDir) {
  if (rawDir === '1' || rawDir === 1 || String(rawDir).toUpperCase() === 'OUTBOUND') {
    return 'direction1';
  }
  if (rawDir === '2' || rawDir === 2 || String(rawDir).toUpperCase() === 'INBOUND') {
    return 'direction2';
  }
  return 'direction1';
}

function handleMessage(rawText) {
  const trimmed = rawText.trim();
  if (!trimmed) return;
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return;

  let data;
  try {
    data = JSON.parse(trimmed);
  } catch (err) {
    stats.parseErrors += 1;
    stats.lastError = err.message;
    return;
  }

  const line = String(data.line ?? data.LinePublicNumber ?? '');
  if (!TARGET_LINES.includes(line)) return;

  const dirKey = normalizeDirection(data.direction ?? data.Direction);
  const item = {
    line,
    journey: data.journey ?? data.JourneyNumber ?? null,
    stop: data.stop ?? data.TimingPointCode ?? null,
    expectedDeparture: data.expectedDeparture ?? data.ExpectedDepartureTime ?? null,
    status: data.status ?? 'OK',
  };

  departures[dirKey] = [item, ...departures[dirKey]].slice(0, 25);
  departures.updatedAt = new Date().toISOString();
}

async function startCollector() {
  const sock = new zmq.Subscriber();
  await sock.connect(ZMQ_ENDPOINT);
  sock.subscribe(TOPIC);
  console.log(`ZMQ verbonden met ${ZMQ_ENDPOINT} op topic ${TOPIC} (lijnen: ${TARGET_LINES.join(', ')})`);

  for await (const [topicBuf, msgBuf] of sock) {
    stats.messagesReceived += 1;
    stats.lastTopic = topicBuf ? topicBuf.toString('utf8') : TOPIC;
    try {
      const text = decodePayload(msgBuf);
      handleMessage(text);
    } catch (err) {
      stats.parseErrors += 1;
      stats.lastError = err.message;
    }
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');

  if (req.url === '/lijn166.json') {
    res.end(JSON.stringify(departures));
    return;
  }

  if (req.url === '/status.json') {
    res.end(JSON.stringify({ lines: TARGET_LINES, departuresUpdatedAt: departures.updatedAt, stats }));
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
