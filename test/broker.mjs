// Tiny MQTT-over-WebSocket broker for local tests. No dependencies.
import http from "node:http";
import { createHash } from "node:crypto";

const GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function wsFrame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | opcode;
    head[1] = 126;
    head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | opcode;
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([head, payload]);
}

function mqttPublish(topic, payload, retain) {
  const topicBuf = Buffer.from(topic);
  const head = Buffer.alloc(2);
  head.writeUInt16BE(topicBuf.length);
  const body = Buffer.concat([head, topicBuf, payload]);
  const rem = encodeRem(body.length);
  return Buffer.concat([Buffer.from([retain ? 0x31 : 0x30]), rem, body]);
}

function encodeRem(len) {
  const out = [];
  do {
    let b = len % 128;
    len = Math.floor(len / 128);
    if (len > 0) b |= 0x80;
    out.push(b);
  } while (len > 0);
  return Buffer.from(out);
}

function takePackets(buf) {
  const packets = [];
  let i = 0;
  while (i < buf.length) {
    if (i + 2 > buf.length) break;
    let rem = 0;
    let mul = 1;
    let p = i + 1;
    let ok = false;
    for (let k = 0; k < 4; k++) {
      if (p >= buf.length) return { packets, rest: buf.subarray(i) };
      const b = buf[p++];
      rem += (b & 127) * mul;
      mul *= 128;
      if ((b & 128) === 0) {
        ok = true;
        break;
      }
    }
    if (!ok || p + rem > buf.length) return { packets, rest: buf.subarray(i) };
    packets.push({ first: buf[i], body: buf.subarray(p, p + rem) });
    i = p + rem;
  }
  return { packets, rest: buf.subarray(i) };
}

export function startBroker({ delayMs = 0 } = {}) {
  const sockets = new Set();
  const subs = new Map();
  const retained = new Map();

  function send(sock, opcode, payload) {
    if (sock.destroyed) return;
    try {
      sock.write(wsFrame(opcode, payload));
    } catch {
      /* gone */
    }
  }

  function fanout(topic, payload, retainFlag) {
    const set = subs.get(topic);
    if (!set || set.size === 0) return;
    const frame = wsFrame(2, mqttPublish(topic, payload, retainFlag));
    const write = () => {
      for (const sock of set) {
        if (sock.destroyed) continue;
        try {
          sock.write(frame);
        } catch {
          /* gone */
        }
      }
    };
    if (delayMs > 0) setTimeout(write, delayMs);
    else write();
  }

  function addSub(sock, topic) {
    let set = subs.get(topic);
    if (!set) {
      set = new Set();
      subs.set(topic, set);
    }
    set.add(sock);
    sock.topics.add(topic);
    if (process.env.BROKER_LOG) console.log("sub", topic, "n", set.size);
    if (retained.has(topic)) {
      send(sock, 2, mqttPublish(topic, retained.get(topic), true));
    }
  }

  function dropSock(sock) {
    sockets.delete(sock);
    for (const topic of sock.topics || []) subs.get(topic)?.delete(sock);
  }

  function handleMqtt(sock, buf) {
    sock.mqttBuf = Buffer.concat([sock.mqttBuf, buf]);
    const { packets, rest } = takePackets(sock.mqttBuf);
    sock.mqttBuf = Buffer.from(rest);
    for (const pkt of packets) {
      const type = pkt.first >> 4;
      const body = pkt.body;
      if (type === 1) send(sock, 2, Buffer.from([0x20, 0x02, 0x00, 0x00]));
      else if (type === 8) {
        const pid = body.length >= 2 ? body.readUInt16BE(0) : 1;
        let off = 2;
        const codes = [];
        while (off + 3 <= body.length) {
          const tlen = body.readUInt16BE(off);
          const topic = body.subarray(off + 2, off + 2 + tlen).toString();
          off += 2 + tlen + 1;
          addSub(sock, topic);
          codes.push(0);
        }
        const ack = Buffer.concat([
          Buffer.from([0x90, 2 + codes.length, pid >> 8, pid & 255]),
          Buffer.from(codes),
        ]);
        send(sock, 2, ack);
      } else if (type === 3) {
        if (body.length < 2) continue;
        const tlen = body.readUInt16BE(0);
        const topic = body.subarray(2, 2 + tlen).toString();
        let off = 2 + tlen;
        const qos = (pkt.first >> 1) & 3;
        let pid = 0;
        if (qos > 0 && off + 2 <= body.length) {
          pid = body.readUInt16BE(off);
          off += 2;
        }
        const payload = Buffer.from(body.subarray(off));
        const retain = (pkt.first & 1) === 1;
        if (retain) {
          if (payload.length === 0) retained.delete(topic);
          else retained.set(topic, payload);
        }
        if (process.env.BROKER_LOG) console.log("pub", topic, "subs", subs.get(topic)?.size || 0, "bytes", payload.length);
        fanout(topic, payload, false);
        if (qos === 1) send(sock, 2, Buffer.from([0x40, 0x02, pid >> 8, pid & 255]));
      } else if (type === 12) send(sock, 2, Buffer.from([0xd0, 0x00]));
      else if (type === 14) {
        try {
          sock.end();
        } catch {
          /* ignore */
        }
      }
    }
  }

  function onFrame(sock, fin, opcode, payload) {
    if (opcode === 0) {
      sock.frag.push(payload);
      if (fin) {
        const full = Buffer.concat(sock.frag);
        const op = sock.fragOp;
        sock.frag = [];
        onFrame(sock, true, op, full);
      }
      return;
    }
    if (!fin) {
      sock.fragOp = opcode;
      sock.frag = [payload];
      return;
    }
    if (opcode === 8) {
      send(sock, 8, Buffer.alloc(0));
      sock.end();
      return;
    }
    if (opcode === 9) {
      send(sock, 10, payload);
      return;
    }
    if (opcode === 1 || opcode === 2) handleMqtt(sock, payload);
  }

  function consume(sock) {
    let buf = sock.wsBuf;
    let o = 0;
    while (o + 2 <= buf.length) {
      const b0 = buf[o];
      const b1 = buf[o + 1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let p = o + 2;
      if (len === 126) {
        if (p + 2 > buf.length) break;
        len = buf.readUInt16BE(p);
        p += 2;
      } else if (len === 127) {
        if (p + 8 > buf.length) break;
        len = Number(buf.readBigUInt64BE(p));
        p += 8;
      }
      const maskLen = masked ? 4 : 0;
      if (p + maskLen + len > buf.length) break;
      let payload = buf.subarray(p + maskLen, p + maskLen + len);
      if (masked) {
        const mask = buf.subarray(p, p + 4);
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      } else payload = Buffer.from(payload);
      onFrame(sock, fin, opcode, payload);
      o = p + maskLen + len;
    }
    sock.wsBuf = buf.subarray(o);
  }

  const server = http.createServer((req, res) => {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("buzzer-test-broker");
  });

  server.on("upgrade", (req, socket, head) => {
    const key = req.headers["sec-websocket-key"];
    if (!key) {
      socket.destroy();
      return;
    }
    const accept = createHash("sha1").update(key + GUID).digest("base64");
    const proto = String(req.headers["sec-websocket-protocol"] || "");
    const selected = proto.split(",").map((s) => s.trim()).includes("mqtt") ? "mqtt" : "";
    socket.setNoDelay(true);
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
        "Upgrade: websocket\r\n" +
        "Connection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\n` +
        (selected ? `Sec-WebSocket-Protocol: ${selected}\r\n` : "") +
        "\r\n"
    );
    socket.wsBuf = head && head.length ? Buffer.from(head) : Buffer.alloc(0);
    socket.mqttBuf = Buffer.alloc(0);
    socket.topics = new Set();
    socket.frag = [];
    socket.fragOp = 0;
    sockets.add(socket);
    socket.on("data", (chunk) => {
      socket.wsBuf = Buffer.concat([socket.wsBuf, chunk]);
      try {
        consume(socket);
      } catch (err) {
        console.error("broker frame", err);
        socket.destroy();
      }
    });
    socket.on("close", () => dropSock(socket));
    socket.on("error", () => dropSock(socket));
    if (socket.wsBuf.length) consume(socket);
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const port = server.address().port;
      resolve({
        port,
        url: `ws://127.0.0.1:${port}`,
        close: () =>
          new Promise((done) => {
            for (const sock of sockets) sock.destroy();
            server.close(() => done());
          }),
      });
    });
  });
}
