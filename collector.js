const zlib = require('zlib');

let gzipDecoded = 0;

function decodePayload(buf) {
  if (!Buffer.isBuffer(buf)) buf = Buffer.from(buf);
  const isGzip = buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b;
  if (isGzip) {
    gzipDecoded += 1;
    return zlib.gunzipSync(buf).toString('utf8');
  }
  return buf.toString('utf8');
}
