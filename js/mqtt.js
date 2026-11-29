// Minimal MQTT 3.1.1 client over WebSockets. QoS 0 plus PUBACK for QoS 1.

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function concat(parts) {
  let n = 0;
  for (const p of parts) n += p.length;
  const out = new Uint8Array(n);
  let o = 0;
  for (const p of parts) {
    out.set(p, o);
    o += p.length;
  }
  return out;
}

function encRem(len) {
  const out = [];
  do {
    let b = len % 128;
    len = Math.floor(len / 128);
    if (len > 0) b |= 128;
    out.push(b);
  } while (len > 0);
  return Uint8Array.from(out);
}

function encStr(s) {
  const b = encoder.encode(String(s));
  const out = new Uint8Array(2 + b.length);
  out[0] = b.length >> 8;
  out[1] = b.length & 255;
  out.set(b, 2);
  return out;
}

function packet(typeByte, body) {
  return concat([Uint8Array.of(typeByte), encRem(body.length), body]);
}

function connectPacket(clientId, username, password) {
  let flags = 0x02;
  const parts = [encStr("MQTT")];
  const tail = [encStr(clientId)];
  if (username) {
    flags |= 0x80;
    tail.push(encStr(username));
    if (password != null) {
      flags |= 0x40;
      tail.push(encStr(password));
    }
  }
  parts.push(Uint8Array.of(0x04, flags, 0x00, 20));
  parts.push(...tail);
  return packet(0x10, concat(parts));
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
      if (p >= buf.length) return { packets, rest: buf.slice(i) };
      const b = buf[p++];
      rem += (b & 127) * mul;
      mul *= 128;
      if ((b & 128) === 0) {
        ok = true;
        break;
      }
    }
    if (!ok || rem > 1048576 || p + rem > buf.length) {
      return { packets, rest: ok && rem > 1048576 ? new Uint8Array(0) : buf.slice(i) };
    }
    packets.push({ first: buf[i], body: buf.slice(p, p + rem) });
    i = p + rem;
  }
  return { packets, rest: buf.slice(i) };
}

function toBytes(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data.slice(0));
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength));
  }
  return null;
}

function makeMqttId() {
  const bytes = new Uint8Array(10);
  crypto.getRandomValues(bytes);
  let s = "bz";
  for (const b of bytes) s += (b % 36).toString(36);
  return s;
}

export function createClient({ brokers, onMessage, onStatus }) {
  let stopped = false;
  let ws = null;
  let online = false;
  let connecting = false;
  let activeIndex = 0;
  let attempt = 0;
  let incoming = new Uint8Array(0);
  let lastRx = Date.now();
  let packetId = 1;
  let pingTimer = null;
  let reconnectTimer = null;
  const subs = new Set();
  let queue = [];
  const mqttClientId = makeMqttId();

  function emit(status) {
    try {
      onStatus?.(status);
    } catch {
      /* app render must not kill the socket */
    }
  }

  function stopPing() {
    if (pingTimer) clearInterval(pingTimer);
    pingTimer = null;
  }

  function sendRaw(bytes) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(bytes);
      } catch {
        /* drop; reconnect covers it */
      }
    }
  }

  function sendSubscribe(topic) {
    const pid = packetId++;
    if (packetId > 65535) packetId = 1;
    const body = concat([Uint8Array.of(pid >> 8, pid & 255), encStr(topic), Uint8Array.of(0)]);
    sendRaw(packet(0x82, body));
  }

  function resubscribe() {
    for (const topic of subs) sendSubscribe(topic);
  }

  function flush() {
    const pending = queue;
    queue = [];
    for (const pkt of pending) sendRaw(pkt);
  }

  function startPing() {
    stopPing();
    pingTimer = setInterval(() => sendRaw(new Uint8Array([0xc0, 0x00])), 10000);
  }

  function handlePublish(pkt) {
    const body = pkt.body;
    if (body.length < 2) return;
    const tlen = (body[0] << 8) | body[1];
    if (tlen < 0 || 2 + tlen > body.length) return;
    const topic = decoder.decode(body.subarray(2, 2 + tlen));
    let off = 2 + tlen;
    const qos = (pkt.first >> 1) & 3;
    if (qos > 0) {
      if (off + 2 > body.length) return;
      const hi = body[off];
      const lo = body[off + 1];
      off += 2;
      if (qos === 1) sendRaw(Uint8Array.of(0x40, 0x02, hi, lo));
    }
    const payload = decoder.decode(body.subarray(off));
    try {
      onMessage?.(topic, payload);
    } catch {
      /* ignore app errors */
    }
  }

  function scheduleReconnect() {
    if (stopped || reconnectTimer) return;
    const delay = Math.min(4000, 350 * 2 ** Math.min(attempt, 4));
    attempt += 1;
    emit("offline");
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (stopped) return;
      emit("connecting");
      openFrom(activeIndex);
    }, delay);
  }

  function attemptConnection(broker) {
    return new Promise((resolve, reject) => {
      let settled = false;
      let sock;
      incoming = new Uint8Array(0);
      const timer = setTimeout(() => fail(new Error("timeout")), 5000);

      function fail(err) {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (sock) {
          sock.onopen = null;
          sock.onmessage = null;
          sock.onerror = null;
          sock.onclose = null;
          try {
            sock.close();
          } catch {
            /* already closing */
          }
        }
        if (ws === sock) ws = null;
        reject(err);
      }

      function succeed() {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve();
      }

      try {
        sock = new WebSocket(broker.url, ["mqtt"]);
      } catch (err) {
        clearTimeout(timer);
        reject(err);
        return;
      }
      ws = sock;
      sock.binaryType = "arraybuffer";

      sock.onerror = () => fail(new Error("socket"));
      sock.onclose = () => {
        if (!settled) {
          fail(new Error("closed"));
          return;
        }
        if (sock !== ws || stopped || !online) return;
        online = false;
        stopPing();
        ws = null;
        scheduleReconnect();
      };
      sock.onopen = () => {
        try {
          sock.send(connectPacket(mqttClientId, broker.username, broker.password));
        } catch (err) {
          fail(err);
        }
      };
      sock.onmessage = (ev) => {
        const bytes = toBytes(ev.data);
        if (!bytes) return;
        incoming = concat([incoming, bytes]);
        if (incoming.length > 131072) incoming = new Uint8Array(0);
        const taken = takePackets(incoming);
        incoming = taken.rest;
        for (const pkt of taken.packets) {
          const type = pkt.first >> 4;
          if (!online) {
            if (type !== 2) continue;
            const code = pkt.body[1] ?? 255;
            if (code !== 0) {
              fail(new Error("connack " + code));
              return;
            }
            online = true;
            connecting = false;
            lastRx = Date.now();
            resubscribe();
            flush();
            startPing();
            succeed();
            emit("online");
            continue;
          }
          lastRx = Date.now();
          if (type === 3) handlePublish(pkt);
        }
      };
    });
  }

  function openFrom(startIdx) {
    if (stopped || connecting) return;
    connecting = true;
    const order = brokers.map((_, i) => (startIdx + i) % brokers.length);
    const tryNext = (n) => {
      if (stopped) {
        connecting = false;
        return;
      }
      if (n >= order.length) {
        connecting = false;
        scheduleReconnect();
        return;
      }
      const idx = order[n];
      attemptConnection(brokers[idx])
        .then(() => {
          connecting = false;
          activeIndex = idx;
          attempt = 0;
        })
        .catch(() => {
          if (ws) {
            const sock = ws;
            ws = null;
            sock.onopen = null;
            sock.onmessage = null;
            sock.onerror = null;
            sock.onclose = null;
            try {
              sock.close();
            } catch {
              /* ignore */
            }
          }
          online = false;
          tryNext(n + 1);
        });
    };
    tryNext(0);
  }

  emit("connecting");
  openFrom(0);

  return {
    get lastRx() {
      return lastRx;
    },
    publish(topic, payload, retain = false) {
      const body = concat([encStr(topic), encoder.encode(String(payload))]);
      const pkt = packet(retain ? 0x31 : 0x30, body);
      if (online) sendRaw(pkt);
      else {
        queue.push(pkt);
        if (queue.length > 40) queue.shift();
      }
    },
    subscribe(topic) {
      subs.add(topic);
      if (online) sendSubscribe(topic);
    },
    close() {
      stopped = true;
      online = false;
      connecting = false;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      reconnectTimer = null;
      stopPing();
      if (!ws) return;
      const sock = ws;
      ws = null;
      sock.onopen = null;
      sock.onmessage = null;
      sock.onerror = null;
      sock.onclose = null;
      try {
        if (sock.readyState === WebSocket.OPEN) sock.send(new Uint8Array([0xe0, 0x00]));
      } catch {
        /* ignore */
      }
      try {
        sock.close();
      } catch {
        /* ignore */
      }
    },
    drop() {
      if (ws) {
        try {
          ws.close();
        } catch {
          /* ignore */
        }
      }
    },
  };
}
