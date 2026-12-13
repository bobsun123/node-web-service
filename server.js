const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = 8080;
const UUID = (process.env.UUID || '00000000-0000-4000-8000-000000000000').toLowerCase();
const NODE_US = process.env.NODE_US || '';
const NODE_SG = process.env.NODE_SG || '';
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function subLink(host, remark) {
  return 'vless://' + UUID + '@' + host + ':443' +
    '?encryption=none&security=tls&type=ws&host=' + host +
    '&path=%2Fws#' + encodeURIComponent(remark);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (url.pathname === '/sub') {
    const links = [];
    if (NODE_US) links.push(subLink(NODE_US, '美国加利福尼亚机房'));
    if (NODE_SG) links.push(subLink(NODE_SG, '新加坡机房'));
    if (!links.length) links.push(subLink(req.headers.host, '节点'));
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(Buffer.from(links.join('\n'), 'utf8').toString('base64'));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req);
    });
  } else {
    socket.destroy();
  }
});

wss.on('connection', (ws) => {
  let headerParsed = false;
  let tcp = null;
  let buffer = Buffer.alloc(0);

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerParsed) {
      if (tcp && tcp.writable) tcp.write(chunk);
      return;
    }
    buffer = Buffer.concat([buffer, chunk]);
    if (buffer.length < 22) return;
    try {
      const version = buffer[0];
      const uuid = buffer.subarray(1, 17);
      if (!uuid.equals(UUID_BYTES)) { ws.close(); return; }
      const addonsLen = buffer[17];
      let offset = 18 + addonsLen;
      if (buffer.length < offset + 4) return;
      const command = buffer[offset]; offset += 1;
      if (command !== 1) { ws.close(); return; }
      const port = buffer.readUInt16BE(offset); offset += 2;
      const addrType = buffer[offset]; offset += 1;
      let host;
      if (addrType === 1) {
        if (buffer.length < offset + 4) return;
        host = Array.from(buffer.subarray(offset, offset + 4)).join('.');
        offset += 4;
      } else if (addrType === 2) {
        if (buffer.length < offset + 1) return;
        const len = buffer[offset]; offset += 1;
        if (buffer.length < offset + len) return;
        host = buffer.subarray(offset, offset + len).toString('utf8');
        offset += len;
      } else if (addrType === 3) {
        if (buffer.length < offset + 16) return;
        const parts = [];
        for (let i = 0; i < 16; i += 2) {
          parts.push(buffer.readUInt16BE(offset + i).toString(16));
        }
        host = parts.join(':');
        offset += 16;
      } else {
        ws.close();
        return;
      }

      headerParsed = true;
      const payload = buffer.subarray(offset);
      buffer = Buffer.alloc(0);

      tcp = net.connect(port, host, () => {
        if (ws.readyState === 1) ws.send(Buffer.from([version, 0]));
        if (payload.length) tcp.write(payload);
      });
      tcp.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
      tcp.on('error', () => { try { ws.close(); } catch (e) {} });
      tcp.on('close', () => { try { ws.close(); } catch (e) {} });
    } catch (e) {
      try { ws.close(); } catch (err) {}
    }
  });

  ws.on('close', () => { if (tcp) tcp.destroy(); });
  ws.on('error', () => { if (tcp) tcp.destroy(); });
});

server.listen(PORT, () => {
  console.log('listening on ' + PORT);
});
