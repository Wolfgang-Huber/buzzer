import { createClient } from "./mqtt.js";

const KEY = "buzzer-v1";
const PALETTE = ["#ff4d3a", "#3d8bfd", "#ffc107", "#3ddc84", "#c077ff", "#ff8a1e", "#2ad4c8", "#ff5ca8"];
const BROKERS = [
  { url: "wss://public.cloud.shiftr.io/mqtt", username: "public", password: "public" },
  { url: "wss://broker.hivemq.com:8884/mqtt" },
  { url: "wss://broker.emqx.io:8084/mqtt" },
];

const params = new URLSearchParams(location.search);
const debug = params.has("debug");

const $ = (id) => document.getElementById(id);
const viewHome = $("view-home");
const viewSetup = $("view-setup");
const viewMod = $("view-mod");
const viewPlayer = $("view-player");
const pinEl = $("pin");
const nameEl = $("name");
const nameField = $("field-name");
const setupTitle = $("setup-title");
const setupLead = $("setup-lead");
const setupError = $("setup-error");
const setupSubmit = $("setup-submit");
const toggleEl = $("toggle-results");
const buzzEl = $("buzz");

let store = load() || {};
let clientId = "";
let client = null;
let gen = 0;
let screen = "home";
let setupRole = "player";
let role = null;
let error = "";
let net = "idle";
let currentPin = "";
let topicsNow = null;
let myName = "";

let owning = false;
let foreignLive = false;
let round = 1;
let phase = "open";
let showResults = true;
let buzzes = [];
let firstAt = 0;
let players = new Map();
let colors = {};
let inbox = [];
let claimTimer = null;
let pulseTimer = null;
let pruneTimer = null;
let stateTimer = null;

let game = null;
let modHere = false;
let modSearch = false;
let lastModAt = 0;
let buzzedRound = -1;
let joinTimer = null;
let searchTimer = null;
let nextLockUntil = 0;

let audioCtx = null;

function load() {
  try {
    return JSON.parse(localStorage.getItem(KEY)) || null;
  } catch {
    return null;
  }
}

function save(patch) {
  store = { ...store, ...patch };
  localStorage.setItem(KEY, JSON.stringify(store));
  return store;
}

function uid() {
  if (crypto.randomUUID) return crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

function sanitize(name) {
  return String(name || "").replace(/\s+/g, " ").trim().slice(0, 20);
}

function validId(id) {
  return typeof id === "string" && /^[0-9a-f-]{8,40}$/i.test(id);
}

function safeHex(c) {
  return /^#[0-9a-fA-F]{6}$/.test(c || "") ? c.toLowerCase() : "#ff4d3a";
}

function inkFor(hex) {
  const n = parseInt(hex.slice(1), 16);
  const r = (n >> 16) & 255;
  const g = (n >> 8) & 255;
  const b = n & 255;
  const l = (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
  return l > 0.62 ? "#1a1408" : "#fffaf3";
}

function deepFor(hex) {
  const n = parseInt(hex.slice(1), 16);
  const ch = (v) => Math.max(0, Math.round(v * 0.52)).toString(16).padStart(2, "0");
  return "#" + ch((n >> 16) & 255) + ch((n >> 8) & 255) + ch(n & 255);
}

function formatDelta(ms) {
  const text = (Math.max(0, ms) / 1000).toFixed(2).replace(".", ",");
  return `+${text} s`;
}

function topicFor(pin) {
  const base = `whbz/v1/${pin}`;
  return {
    mod: `${base}/mod`,
    state: `${base}/state`,
    join: `${base}/join`,
    buzz: `${base}/buzz`,
  };
}

function brokerList() {
  const one = params.get("broker");
  if (one && /^wss?:\/\/[\w.-]+(?::\d+)?(?:\/[\w./-]*)?$/.test(one)) return [{ url: one }];
  return BROKERS;
}

function parse(payload) {
  if (!payload) return null;
  try {
    return JSON.parse(payload);
  } catch {
    return null;
  }
}

function unlockAudio() {
  try {
    if (!audioCtx) audioCtx = new AudioContext();
    if (audioCtx.state === "suspended") audioCtx.resume();
    const buf = audioCtx.createBuffer(1, 1, 22050);
    const src = audioCtx.createBufferSource();
    src.buffer = buf;
    src.connect(audioCtx.destination);
    src.start(0);
  } catch {
    /* iOS may block until a gesture; the buzz still counts */
  }
}

function playBuzz(short) {
  try {
    if (!audioCtx || audioCtx.state !== "running") return;
    const t = audioCtx.currentTime;
    const dur = short ? 0.09 : 0.22;
    const gain = audioCtx.createGain();
    gain.connect(audioCtx.destination);
    gain.gain.setValueAtTime(0.0001, t);
    gain.gain.exponentialRampToValueAtTime(short ? 0.12 : 0.25, t + 0.008);
    gain.gain.exponentialRampToValueAtTime(0.0001, t + dur);
    for (const freq of short ? [180] : [146, 156]) {
      const osc = audioCtx.createOscillator();
      osc.type = "square";
      osc.frequency.value = freq;
      osc.connect(gain);
      osc.start(t);
      osc.stop(t + dur + 0.02);
    }
  } catch {
    /* sound is optional */
  }
}

function stopModLoops() {
  clearInterval(pulseTimer);
  clearInterval(pruneTimer);
  clearInterval(stateTimer);
  pulseTimer = pruneTimer = stateTimer = null;
}

function stopJoinLoop() {
  clearInterval(joinTimer);
  joinTimer = null;
}

function startJoinLoop() {
  stopJoinLoop();
  joinTimer = setInterval(sendJoin, 1500);
}

function shutdownClient() {
  stopModLoops();
  stopJoinLoop();
  clearTimeout(claimTimer);
  clearTimeout(searchTimer);
  claimTimer = null;
  searchTimer = null;
  if (!client) return;
  const current = client;
  client = null;
  current.close();
}

function colorFor(id) {
  if (colors[id] && PALETTE.includes(colors[id])) return colors[id];
  const used = new Set(Object.values(colors));
  const free = PALETTE.find((c) => !used.has(c));
  const color = free || PALETTE[Object.keys(colors).length % PALETTE.length];
  colors[id] = color;
  save({ colorPin: currentPin, colorMap: colors });
  return color;
}

function playerList() {
  return [...players.values()]
    .sort((a, b) => a.firstSeen - b.firstSeen)
    .map((p) => ({ id: p.id, name: p.name, color: p.color }));
}

function pulse() {
  if (!owning || !client) return;
  client.publish(topicsNow.mod, JSON.stringify({ v: 1, modId: clientId, ts: Date.now() }), true);
}

function broadcast() {
  if (!owning || !client) return;
  const full = {
    v: 1,
    modId: clientId,
    round,
    phase,
    showResults,
    players: playerList(),
    buzzes,
    winnerId: buzzes[0]?.id || null,
  };
  const pub = showResults ? full : { ...full, buzzes: [], winnerId: null };
  client.publish(topicsNow.state, JSON.stringify(pub), true);
  save({
    active: true,
    role: "mod",
    pin: currentPin,
    showResults,
    colorPin: currentPin,
    colorMap: colors,
    snapshot: { pin: currentPin, round, phase, buzzes, firstAt, ts: Date.now() },
  });
  render();
}

function startModLoops() {
  stopModLoops();
  pulseTimer = setInterval(pulse, 2000);
  stateTimer = setInterval(() => {
    if (owning) broadcast();
  }, 5000);
  pruneTimer = setInterval(() => {
    if (!owning) return;
    const now = Date.now();
    let changed = false;
    for (const [id, p] of players) {
      if (now - p.lastSeen > 8000) {
        players.delete(id);
        changed = true;
      }
    }
    if (changed) broadcast();
  }, 1000);
}

function touchPlayer(id, name) {
  const clean = sanitize(name) || "Unbekannt";
  const prev = players.get(id);
  if (!prev) {
    players.set(id, {
      id,
      name: clean,
      color: colorFor(id),
      firstSeen: Date.now(),
      lastSeen: Date.now(),
    });
    return true;
  }
  prev.lastSeen = Date.now();
  if (clean !== "Unbekannt" && prev.name !== clean) {
    prev.name = clean;
    for (const b of buzzes) if (b.id === id) b.name = clean;
    return true;
  }
  return false;
}

function onJoin(msg) {
  if (!msg || msg.v !== 1 || !validId(msg.id)) return;
  if (touchPlayer(msg.id, msg.name)) broadcast();
}

function onBuzz(msg) {
  if (!owning || !msg || msg.v !== 1 || !validId(msg.id)) return;
  if (msg.round !== round) return;
  if (buzzes.some((b) => b.id === msg.id)) return;
  touchPlayer(msg.id, msg.name);
  const now = Date.now();
  if (buzzes.length === 0) {
    firstAt = now;
    phase = "locked";
    playBuzz(false);
  } else {
    playBuzz(true);
  }
  const p = players.get(msg.id);
  buzzes.push({
    id: msg.id,
    name: p.name,
    color: p.color,
    deltaMs: now - firstAt,
  });
  broadcast();
}

function replay(item) {
  if (item.topic === topicsNow.join) onJoin(parse(item.payload));
  else if (item.topic === topicsNow.buzz) onBuzz(parse(item.payload));
}

function failPin() {
  owning = false;
  foreignLive = false;
  inbox = [];
  stopModLoops();
  clearTimeout(claimTimer);
  gen += 1;
  if (client) {
    const current = client;
    client = null;
    current.close();
  }
  save({ active: false });
  setupRole = "mod";
  screen = "setup";
  error = "Diese PIN wird gerade verwendet. Wähl eine andere, oder warte, bis der Raum frei ist.";
  pinEl.value = currentPin;
  net = "idle";
  render();
}

function scheduleClaim() {
  clearTimeout(claimTimer);
  claimTimer = setTimeout(() => {
    if (foreignLive) {
      failPin();
      return;
    }
    owning = true;
    const pending = inbox;
    inbox = [];
    for (const item of pending) replay(item);
    pulse();
    broadcast();
    startModLoops();
  }, 500);
}

function onForeignMod(payload) {
  const msg = parse(payload);
  if (!msg || msg.v !== 1 || !validId(msg.modId) || msg.modId === clientId) return;
  const age = Date.now() - Number(msg.ts);
  if (!(age < 15000 && age > -60000)) return;
  foreignLive = true;
  if (!owning) return;
  if (msg.modId < clientId) failPin();
  else pulse();
}

function onModSocketUp() {
  owning = false;
  foreignLive = false;
  inbox = [];
  client.subscribe(topicsNow.mod);
  client.subscribe(topicsNow.join);
  client.subscribe(topicsNow.buzz);
  scheduleClaim();
}

function sendJoin() {
  if (!client || role !== "player") return;
  client.publish(topicsNow.join, JSON.stringify({ v: 1, id: clientId, name: myName, ts: Date.now() }));
}

function onPlayerSocketUp() {
  client.subscribe(topicsNow.mod);
  client.subscribe(topicsNow.state);
  if (Date.now() - lastModAt > 8000) modHere = false;
  modSearch = !modHere;
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => {
    modSearch = false;
    if (!modHere) render();
  }, 2500);
  sendJoin();
  startJoinLoop();
}

function onPresence(payload) {
  if (!payload) {
    modHere = false;
    modSearch = false;
    render();
    return;
  }
  const msg = parse(payload);
  if (!msg || msg.v !== 1 || !validId(msg.modId)) return;
  const age = Date.now() - Number(msg.ts);
  if (!(age < 15000 && age > -60000)) {
    modHere = false;
    modSearch = false;
    render();
    return;
  }
  lastModAt = Date.now();
  modHere = true;
  modSearch = false;
  render();
}

function onState(payload) {
  if (!payload) {
    game = null;
    buzzedRound = -1;
    render();
    return;
  }
  const msg = parse(payload);
  if (!msg || msg.v !== 1 || typeof msg.round !== "number") return;
  if (game && msg.round !== game.round) buzzedRound = -1;
  game = msg;
  if (msg.modId) {
    modHere = true;
    modSearch = false;
    lastModAt = Date.now();
  }
  render();
  sendJoin();
}

function onMsg(topic, payload) {
  if (!topicsNow) return;
  if (role === "mod" && !owning && (topic === topicsNow.join || topic === topicsNow.buzz)) {
    inbox.push({ topic, payload });
    if (inbox.length > 50) inbox.shift();
    return;
  }
  if (topic === topicsNow.mod) {
    if (role === "mod") onForeignMod(payload);
    else onPresence(payload);
    return;
  }
  if (topic === topicsNow.state && role === "player") onState(payload);
  else if (topic === topicsNow.join && role === "mod") onJoin(parse(payload));
  else if (topic === topicsNow.buzz && role === "mod") onBuzz(parse(payload));
}

function connect() {
  shutdownClient();
  const my = ++gen;
  client = createClient({
    brokers: brokerList(),
    onMessage(topic, payload) {
      if (my !== gen) return;
      onMsg(topic, payload);
    },
    onStatus(status) {
      if (my !== gen) return;
      net = status;
      if (debug && window.__buzzer) window.__buzzer.log.push(status);
      if (status === "online") {
        if (role === "mod") onModSocketUp();
        else onPlayerSocketUp();
      } else if (role === "mod") {
        owning = false;
        stopModLoops();
      }
      render();
    },
  });
}

function restoreMod(pin) {
  const snap = store.snapshot;
  if (snap && snap.pin === pin && Date.now() - snap.ts < 30 * 60 * 1000) {
    round = snap.round || 1;
    phase = snap.phase === "locked" ? "locked" : "open";
    buzzes = Array.isArray(snap.buzzes) ? snap.buzzes : [];
    firstAt = snap.firstAt || 0;
  } else {
    round = 1;
    phase = "open";
    buzzes = [];
    firstAt = 0;
  }
  showResults = store.showResults !== false;
  colors = store.colorPin === pin && store.colorMap ? { ...store.colorMap } : {};
  players = new Map();
}

function enterMod(pin) {
  role = "mod";
  currentPin = pin;
  topicsNow = topicFor(pin);
  restoreMod(pin);
  owning = false;
  foreignLive = false;
  screen = "mod";
  error = "";
  connect();
  render();
}

function enterPlayer(pin, name) {
  role = "player";
  currentPin = pin;
  myName = name;
  topicsNow = topicFor(pin);
  game = null;
  modHere = false;
  modSearch = true;
  lastModAt = 0;
  buzzedRound = -1;
  screen = "player";
  error = "";
  connect();
  render();
}

function showSetup(nextRole) {
  setupRole = nextRole;
  screen = "setup";
  error = "";
  pinEl.value = store.pin || "";
  nameEl.value = store.name || "";
  render();
}

function leaveRoom() {
  const current = client;
  const topics = topicsNow;
  const wasOwning = role === "mod" && owning && current && topics;
  owning = false;
  if (wasOwning) {
    current.publish(topics.mod, "", true);
    current.publish(topics.state, "", true);
  }
  stopModLoops();
  stopJoinLoop();
  clearTimeout(claimTimer);
  clearTimeout(searchTimer);
  client = null;
  gen += 1;
  role = null;
  game = null;
  save({ active: false, snapshot: null });
  screen = "home";
  net = "idle";
  error = "";
  render();
  if (current) setTimeout(() => current.close(), wasOwning ? 150 : 0);
}

function nextRound() {
  if (!owning) return;
  round += 1;
  phase = "open";
  buzzes = [];
  firstAt = 0;
  broadcast();
}

function doBuzz() {
  unlockAudio();
  if (role !== "player" || screen !== "player") return;
  if (net !== "online" || !modHere) return;
  if (!game || game.phase !== "open") return;
  if (buzzedRound === game.round) return;
  const roundAt = game.round;
  buzzedRound = roundAt;
  try {
    navigator.vibrate?.(40);
  } catch {
    /* not supported on iOS */
  }
  playBuzz(false);
  const send = () => {
    if (buzzedRound !== roundAt || role !== "player" || !client) return;
    client.publish(
      topicsNow.buzz,
      JSON.stringify({ v: 1, id: clientId, name: myName, round: roundAt })
    );
  };
  send();
  setTimeout(send, 160);
  setTimeout(send, 420);
  render();
}

function connText() {
  if (net === "online") return "Verbunden";
  if (net === "offline") return "Verbindung unterbrochen. Verbinde neu…";
  return "Verbinde…";
}

function dotClass() {
  if (net === "offline") return "bad";
  if (net !== "online") return "wait";
  if (role === "player" && !modHere && !modSearch) return "bad";
  if (role === "mod" && !owning) return "wait";
  return "on";
}

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text != null) node.textContent = text;
  return node;
}

function fillList(list, items, build) {
  list.replaceChildren();
  items.forEach((item, i) => list.append(build(item, i)));
}

function renderSetup() {
  const mod = setupRole === "mod";
  setupTitle.textContent = mod ? "Spielleitung" : "Mitspielen";
  setupLead.textContent = mod
    ? "4–6 Ziffern. Dieselbe PIN auf jedem Handy."
    : "Dieselbe PIN wie bei der Spielleitung, plus dein Name.";
  setupSubmit.textContent = mod ? "Raum öffnen" : "Beitreten";
  nameField.hidden = mod;
  setupError.textContent = error;
  setupError.hidden = !error;
}

function renderMod() {
  $("mod-pin").textContent = currentPin;
  $("mod-conn").textContent = connText();
  $("mod-dot").className = "dot " + dotClass();
  toggleEl.checked = showResults;
  const list = playerList();
  $("mod-count").textContent = list.length ? String(list.length) : "";
  $("mod-empty").hidden = list.length > 0;
  fillList($("mod-players"), list, (p) => {
    const li = el("li", "row");
    li.dataset.color = p.color;
    const sw = el("span", "swatch");
    sw.style.background = p.color;
    li.append(sw, el("span", "pname", p.name));
    return li;
  });
  $("mod-round").textContent = "Runde " + round;
  const order = $("mod-order");
  if (!buzzes.length) {
    $("mod-phase").textContent = "Noch hat niemand gedrückt.";
    order.hidden = true;
    order.replaceChildren();
  } else {
    $("mod-phase").textContent = "";
    order.hidden = false;
    fillList(order, buzzes, (b, i) => {
      const li = el("li", "place" + (i === 0 ? " is-first" : ""));
      li.dataset.name = b.name;
      li.dataset.delta = String(b.deltaMs);
      li.dataset.place = String(i + 1);
      const sw = el("span", "swatch");
      sw.style.background = safeHex(b.color);
      li.append(
        el("span", "rank", String(i + 1)),
        sw,
        el("span", "pname", b.name),
        el("span", "tag", i === 0 ? "zuerst" : formatDelta(b.deltaMs))
      );
      return li;
    });
  }
  const url = new URL(location.href);
  url.search = "";
  url.hash = "";
  $("mod-link").textContent = url.href;
  $("mod-link").hidden = list.length > 0;
  $("mod-next").disabled = !(owning && net === "online");
}

function paintBuzz(color) {
  const hex = safeHex(color);
  buzzEl.style.setProperty("--c", hex);
  buzzEl.style.setProperty("--c-deep", deepFor(hex));
  buzzEl.style.setProperty("--ink", inkFor(hex));
  $("player-swatch").style.background = hex;
}

function renderPlayer() {
  const view = viewPlayer;
  $("player-name").textContent = myName;
  $("player-conn").textContent = connText();
  $("player-dot").className = "dot " + dotClass();
  const reveal = $("player-reveal");
  const sub = $("player-sub");
  view.style.background = "";
  view.style.color = "";
  buzzEl.classList.remove("is-latched", "ready", "is-locked");

  const my = game?.players?.find((p) => p.id === clientId);
  paintBuzz(my?.color || "#ff4d3a");

  const setMode = (mode) => {
    view.dataset.mode = mode;
  };

  if (net !== "online") {
    setMode("wait");
    reveal.hidden = true;
    reveal.textContent = "";
    sub.textContent = connText();
    buzzEl.hidden = false;
    buzzEl.disabled = true;
    buzzEl.textContent = "BUZZ";
    buzzEl.setAttribute("aria-label", "Buzzer, noch nicht verbunden");
    return;
  }

  if (!modHere) {
    buzzEl.disabled = true;
    buzzEl.hidden = false;
    buzzEl.textContent = "BUZZ";
    if (modSearch) {
      setMode("wait");
      reveal.hidden = false;
      reveal.textContent = "Moment";
      sub.textContent = "Suche die Spielleitung…";
    } else {
      setMode("nomod");
      reveal.hidden = false;
      reveal.textContent = "Keine Spielleitung online";
      sub.textContent = "Die Spielleitung muss den Raum mit derselben PIN zuerst öffnen.";
      buzzEl.hidden = true;
    }
    return;
  }

  if (!game) {
    setMode("wait");
    reveal.hidden = false;
    reveal.textContent = "Moment";
    sub.textContent = "Verbinde mit der Runde…";
    buzzEl.hidden = false;
    buzzEl.disabled = true;
    buzzEl.textContent = "BUZZ";
    return;
  }

  if (game.phase === "locked" && game.showResults) {
    const winner = game.buzzes?.[0];
    const iWon = game.winnerId === clientId;
    const color = safeHex(winner?.color || "#ff4d3a");
    setMode("reveal");
    view.style.background = color;
    view.style.color = inkFor(color);
    reveal.hidden = false;
    reveal.textContent = iWon ? "Du" : winner?.name || "Jemand";
    sub.textContent = iWon ? "warst zuerst" : "war zuerst";
    buzzEl.hidden = true;
    buzzEl.disabled = true;
    return;
  }

  if (game.phase === "locked") {
    setMode("locked");
    reveal.hidden = false;
    reveal.textContent = "Runde zu";
    sub.textContent = "Jemand hat gedrückt";
    buzzEl.hidden = false;
    buzzEl.disabled = true;
    buzzEl.textContent = "Sperre";
    buzzEl.classList.add("is-locked");
    buzzEl.setAttribute("aria-label", "Runde ist gesperrt");
    return;
  }

  setMode("open");
  reveal.hidden = true;
  reveal.textContent = "";
  const latched = buzzedRound === game.round;
  sub.textContent = latched ? "Gedrückt…" : "Runde ist offen";
  buzzEl.hidden = false;
  buzzEl.disabled = false;
  buzzEl.textContent = "BUZZ";
  buzzEl.setAttribute("aria-label", "Buzzer drücken");
  buzzEl.classList.toggle("is-latched", latched);
  buzzEl.classList.toggle("ready", !latched);
}

function render() {
  viewHome.classList.toggle("active", screen === "home");
  viewSetup.classList.toggle("active", screen === "setup");
  viewMod.classList.toggle("active", screen === "mod");
  viewPlayer.classList.toggle("active", screen === "player");
  if (screen === "setup") renderSetup();
  if (screen === "mod") renderMod();
  if (screen === "player") renderPlayer();
}

function boot() {
  if (!store.clientId) save({ clientId: uid() });
  clientId = store.clientId;
  if (debug) {
    window.__buzzer = {
      log: [],
      drop() {
        client?.drop();
      },
      audio() {
        return audioCtx ? audioCtx.state : "none";
      },
    };
  }
  const pinOk = /^\d{4,6}$/.test(store.pin || "");
  if (store.active && store.role === "mod" && pinOk) enterMod(store.pin);
  else if (store.active && store.role === "player" && pinOk && sanitize(store.name)) {
    enterPlayer(store.pin, sanitize(store.name));
  } else {
    screen = "home";
    pinEl.value = store.pin || "";
    nameEl.value = store.name || "";
    render();
  }
  document.body.classList.remove("booting");
  document.body.classList.add("ready");
  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("./sw.js").catch(() => {});
  }
}

$("go-mod").addEventListener("click", () => {
  unlockAudio();
  showSetup("mod");
});
$("go-player").addEventListener("click", () => {
  unlockAudio();
  showSetup("player");
});
$("setup-back").addEventListener("click", () => {
  error = "";
  screen = "home";
  render();
});
$("setup-form").addEventListener("submit", (e) => {
  e.preventDefault();
  unlockAudio();
  const pin = pinEl.value.replace(/\D/g, "");
  pinEl.value = pin;
  if (!/^\d{4,6}$/.test(pin)) {
    error = "Die PIN braucht 4 bis 6 Ziffern.";
    render();
    return;
  }
  if (setupRole === "mod") {
    save({ pin, role: "mod", active: true, showResults: store.showResults !== false });
    enterMod(pin);
    return;
  }
  const name = sanitize(nameEl.value);
  if (!name) {
    error = "Bitte gib einen Namen ein.";
    render();
    return;
  }
  save({ pin, name, role: "player", active: true });
  enterPlayer(pin, name);
});

pinEl.addEventListener("input", () => {
  const next = pinEl.value.replace(/\D/g, "").slice(0, 6);
  if (next !== pinEl.value) pinEl.value = next;
  if (error) {
    error = "";
    setupError.hidden = true;
    setupError.textContent = "";
  }
});

toggleEl.addEventListener("change", () => {
  showResults = toggleEl.checked;
  save({ showResults });
  if (owning) broadcast();
});

$("mod-next").addEventListener("pointerdown", (e) => {
  if (e.button && e.button !== 0) return;
  e.preventDefault();
  if (Date.now() < nextLockUntil) return;
  nextLockUntil = Date.now() + 280;
  unlockAudio();
  nextRound();
});
$("mod-next").addEventListener("keydown", (e) => {
  if (e.key !== "Enter" && e.key !== " ") return;
  e.preventDefault();
  if (Date.now() < nextLockUntil) return;
  nextLockUntil = Date.now() + 280;
  unlockAudio();
  nextRound();
});
$("mod-leave").addEventListener("click", leaveRoom);
$("player-leave").addEventListener("click", leaveRoom);

buzzEl.addEventListener("pointerdown", (e) => {
  if (e.button && e.button !== 0) return;
  e.preventDefault();
  buzzEl.classList.add("is-down");
  try {
    buzzEl.setPointerCapture(e.pointerId);
  } catch {
    /* not available for every pointer */
  }
  doBuzz();
}, { passive: false });

function releaseBuzz() {
  buzzEl.classList.remove("is-down");
}
buzzEl.addEventListener("pointerup", releaseBuzz);
buzzEl.addEventListener("pointercancel", releaseBuzz);
buzzEl.addEventListener("lostpointercapture", releaseBuzz);
buzzEl.addEventListener("keydown", (e) => {
  if (e.key !== "Enter" && e.key !== " ") return;
  e.preventDefault();
  doBuzz();
});
buzzEl.addEventListener("contextmenu", (e) => e.preventDefault());

document.addEventListener("pointerdown", unlockAudio, { capture: true });
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState !== "visible" || !client) return;
  if (Date.now() - client.lastRx > 8000) client.drop();
  else if (role === "mod" && owning) pulse();
  else if (role === "player") sendJoin();
});

setInterval(() => {
  if (role !== "player" || !modHere) return;
  if (Date.now() - lastModAt > 8000) {
    modHere = false;
    render();
  }
}, 1000);

boot();
