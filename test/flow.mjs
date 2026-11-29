// End-to-end check: moderator + two players.
// Run: node test/flow.mjs
// Needs puppeteer-core (npm install --prefix /tmp/pw puppeteer-core) and Chrome.
import { createRequire } from "node:module";
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { extname, join, normalize, resolve, sep } from "node:path";
import { createClient } from "../js/mqtt.js";
import { startBroker } from "./broker.mjs";

const require = createRequire("/tmp/pw/package.json");
const puppeteer = require("puppeteer-core");

const ROOT = resolve("/workspace");
const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".png": "image/png",
  ".svg": "image/svg+xml",
  ".webmanifest": "application/manifest+json",
};

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

function formatDelta(ms) {
  return `+${(Math.max(0, ms) / 1000).toFixed(2).replace(".", ",")} s`;
}

function staticServer() {
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url, "http://127.0.0.1");
      let rel = decodeURIComponent(url.pathname);
      if (rel.endsWith("/")) rel += "index.html";
      const full = normalize(join(ROOT, rel));
      if (!full.startsWith(ROOT + sep)) {
        res.writeHead(403);
        res.end();
        return;
      }
      const body = await readFile(full);
      res.writeHead(200, {
        "content-type": TYPES[extname(full)] || "application/octet-stream",
        "cache-control": "no-cache",
      });
      res.end(body);
    } catch {
      res.writeHead(404);
      res.end();
    }
  });
  return new Promise((resolvePromise) => {
    server.listen(0, "127.0.0.1", () => {
      resolvePromise({
        port: server.address().port,
        close: () => new Promise((done) => server.close(() => done())),
      });
    });
  });
}

function onceOnline(brokers) {
  return new Promise((resolvePromise, reject) => {
    const timer = setTimeout(() => reject(new Error("mqtt online timeout")), 4000);
    const client = createClient({
      brokers,
      onMessage() {},
      onStatus(status) {
        if (status === "online") {
          clearTimeout(timer);
          resolvePromise(client);
        }
      },
    });
  });
}

async function protocolCheck(url) {
  const topic = "whbz/selftest/mod";
  const got = [];
  let ready = false;
  let sub;
  sub = createClient({
    brokers: [{ url }],
    onMessage(t, payload) {
      if (t === topic) got.push(payload);
    },
    onStatus(status) {
      if (status === "online") {
        sub.subscribe(topic);
        ready = true;
      }
    },
  });
  const start = Date.now();
  while (!ready && Date.now() - start < 3000) await new Promise((r) => setTimeout(r, 20));
  assert(ready, "protocol: subscriber did not connect");
  const pub = await onceOnline([{ url }]);
  pub.publish(topic, JSON.stringify({ ok: 1 }), true);
  const startLive = Date.now();
  while (!got.length && Date.now() - startLive < 2000) await new Promise((r) => setTimeout(r, 20));
  assert(got.some((p) => p.includes('"ok":1')), "protocol: live publish missing " + JSON.stringify(got));
  const again = [];
  let lateReady = false;
  let late;
  late = createClient({
    brokers: [{ url }],
    onMessage(t, payload) {
      if (t === topic) again.push(payload);
    },
    onStatus(status) {
      if (status === "online") {
        late.subscribe(topic);
        lateReady = true;
      }
    },
  });
  const start2 = Date.now();
  while ((!lateReady || !again.length) && Date.now() - start2 < 2000) await new Promise((r) => setTimeout(r, 20));
  assert(again.some((p) => p.includes('"ok":1')), "protocol: retained message missing " + JSON.stringify(again));
  pub.publish(topic, "", true);
  sub.close();
  pub.close();
  late.close();
}

const press = () => {
  const el = document.querySelector("#buzz");
  el.dispatchEvent(new PointerEvent("pointerdown", {
    bubbles: true,
    cancelable: true,
    pointerId: 1,
    pointerType: "touch",
    isPrimary: true,
    button: 0,
  }));
};

async function newPhone(browser) {
  const ctx = await browser.createBrowserContext();
  const page = await ctx.newPage();
  await page.evaluateOnNewDocument(() => {
    window.__vibes = [];
    navigator.vibrate = (pattern) => {
      window.__vibes.push(pattern);
      return true;
    };
  });
  page.on("pageerror", (err) => console.log("pageerror", err.message));
  page.on("error", (err) => console.log("crash", err.message));
  page.on("console", (msg) => {
    if (msg.type() === "error") console.log("console", msg.text());
  });
  await page.setViewport({ width: 390, height: 844, isMobile: true, hasTouch: true, deviceScaleFactor: 2 });
  return { ctx, page };
}

async function shot(page, name) {
  await page.screenshot({ path: `/tmp/${name}.png` });
}

async function main() {
  const broker = await startBroker({ delayMs: 35 });
  const web = await staticServer();
  const base = `http://127.0.0.1:${web.port}/?debug=1&broker=${encodeURIComponent(broker.url)}`;
  console.log("broker", broker.url);
  console.log("app", base);
  await protocolCheck(broker.url);
  console.log("protocol ok");

  const browser = await puppeteer.launch({
    executablePath: process.env.CHROME || "/usr/bin/google-chrome",
    headless: true,
    args: ["--no-sandbox", "--disable-dev-shm-usage", "--autoplay-policy=no-user-gesture-required"],
  });
  const pages = [];
  try {
    const mod = await newPhone(browser);
    const jorg = await newPhone(browser);
    const maja = await newPhone(browser);
    pages.push(mod.page, jorg.page, maja.page);

    await mod.page.goto(base, { waitUntil: "domcontentloaded" });
    await mod.page.waitForSelector("#go-mod");
    const manifest = await mod.page.evaluate(async () => {
      const res = await fetch("manifest.json");
      return res.json();
    });
    assert(manifest.name === "Buzzer", "manifest name");
    assert(manifest.display === "standalone", "manifest display");
    assert(manifest.orientation === "portrait", "manifest orientation");
    assert(manifest.background_color === "#101218", "manifest background");
    for (const icon of ["icons/icon-180.png", "icons/icon-192.png", "icons/icon-512.png"]) {
      const ok = await mod.page.evaluate(async (path) => (await fetch(path)).ok, icon);
      assert(ok, "missing " + icon);
    }
    const touch = await mod.page.$eval("body", (el) => getComputedStyle(el).touchAction || "auto");
    assert(touch !== "pan-x", "unexpected touch-action " + touch);

    await mod.page.click("#go-mod");
    await mod.page.click("#pin");
    await mod.page.type("#pin", "4821");
    await mod.page.click("#setup-submit");
    await mod.page.waitForFunction(() => document.querySelector("#mod-conn")?.textContent === "Verbunden", { timeout: 8000 });
    await mod.page.waitForFunction(() => !document.querySelector("#mod-next").disabled, { timeout: 4000 });

    async function join(phone, name) {
      await phone.goto(base, { waitUntil: "domcontentloaded" });
      await phone.waitForSelector("#go-player");
      await phone.click("#go-player");
      await phone.click("#pin");
      await phone.type("#pin", "4821");
      await phone.click("#name");
      await phone.type("#name", name);
      await phone.click("#setup-submit");
      try {
        await phone.waitForFunction(
          (expected) => document.querySelector("#player-name")?.textContent === expected,
          { timeout: 8000 },
          name
        );
      } catch (err) {
        const info = await phone.evaluate(() => ({
          href: location.href,
          cls: document.body?.className || "",
          text: document.body?.innerText?.slice(0, 400) || "",
          html: document.documentElement?.outerHTML?.slice(0, 400) || "",
        })).catch((e) => e.message);
        console.log("join failed", name, info);
        throw err;
      }
    }
    await join(jorg.page, "Jörg");
    await join(maja.page, "Maja");
    await mod.page.waitForFunction(() => {
      const text = document.querySelector("#mod-players")?.textContent || "";
      return text.includes("Jörg") && text.includes("Maja");
    }, { timeout: 8000 });

    const colors = await mod.page.$$eval("#mod-players [data-color]", (els) => els.map((el) => el.dataset.color));
    assert(colors.length === 2, "expected 2 players, got " + colors.length);
    assert(colors[0] !== colors[1], "colors should differ");
    assert(colors.every((c) => /^#[0-9a-f]{6}$/.test(c)), "bad color " + colors.join(","));

    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "open" && !document.querySelector("#buzz").disabled);
    await maja.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "open" && !document.querySelector("#buzz").disabled);
    const buzzTouch = await maja.page.$eval("#buzz", (el) => getComputedStyle(el).touchAction);
    assert(buzzTouch === "none", "buzzer touch-action " + buzzTouch);
    const select = await maja.page.$eval("body", (el) => getComputedStyle(el).userSelect);
    assert(select === "none", "user-select " + select);

    await maja.page.evaluate(press);
    await new Promise((r) => setTimeout(r, 15));
    await jorg.page.evaluate(press);
    await mod.page.waitForFunction(() => document.querySelectorAll("#mod-order li").length === 2, { timeout: 4000 });
    const rows = await mod.page.$$eval("#mod-order li", (els) => els.map((el) => ({
      name: el.dataset.name,
      delta: Number(el.dataset.delta),
      tag: el.querySelector(".tag").textContent,
    })));
    assert(rows[0].name === "Maja", "first should be Maja, got " + JSON.stringify(rows));
    assert(rows[1].name === "Jörg", "second should be Jörg, got " + JSON.stringify(rows));
    assert(rows[0].delta === 0, "first delta");
    assert(rows[0].tag === "zuerst", "first label");
    assert(rows[1].delta >= 5, "gap too small " + rows[1].delta);
    assert(rows[1].tag === formatDelta(rows[1].delta), "delta label " + rows[1].tag);

    await maja.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "reveal");
    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "reveal");
    assert((await maja.page.$eval("#player-reveal", (el) => el.textContent)) === "Du", "Maja should see herself");
    assert((await maja.page.$eval("#player-sub", (el) => el.textContent)) === "warst zuerst", "Maja subtitle");
    assert((await jorg.page.$eval("#player-reveal", (el) => el.textContent)) === "Maja", "Jörg should see Maja");
    assert((await jorg.page.$eval("#player-sub", (el) => el.textContent)) === "war zuerst", "Jörg subtitle");
    const vibes = await maja.page.evaluate(() => window.__vibes.length);
    assert(vibes >= 1, "vibrate was not called");
    const audio = await maja.page.evaluate(() => window.__buzzer.audio());
    assert(audio === "running", "audio not running: " + audio);
    await shot(mod.page, "buzzer-mod");
    await shot(maja.page, "buzzer-reveal");

    await jorg.page.evaluate(press);
    await new Promise((r) => setTimeout(r, 80));
    const still = await mod.page.$$eval("#mod-order li", (els) => els.map((el) => el.dataset.name));
    assert(still.join(",") === "Maja,Jörg", "lock should ignore a second press, got " + still.join(","));

    await mod.page.$eval("#toggle-results", (el) => el.click());
    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "locked");
    await maja.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "locked");
    assert((await jorg.page.$eval("#player-reveal", (el) => el.textContent)) === "Runde zu", "hidden reveal title");
    assert((await jorg.page.$eval("#player-sub", (el) => el.textContent)) === "Jemand hat gedrückt", "hidden reveal sub");
    const stage = await jorg.page.$eval("#player-stage", (el) => el.textContent);
    assert(!stage.includes("Maja"), "winner name leaked: " + stage);
    const savedToggle = await mod.page.evaluate(() => JSON.parse(localStorage.getItem("buzzer-v1")).showResults);
    assert(savedToggle === false, "toggle not persisted");

    await mod.page.$eval("#toggle-results", (el) => el.click());
    await jorg.page.waitForFunction(() => document.querySelector("#player-reveal")?.textContent === "Maja");

    await mod.page.$eval("#toggle-results", (el) => el.click());
    await mod.page.reload({ waitUntil: "domcontentloaded" });
    await jorg.page.bringToFront();
    await maja.page.bringToFront();
    await mod.page.waitForFunction(() => {
      const conn = document.querySelector("#mod-conn")?.textContent;
      const toggle = document.querySelector("#toggle-results");
      return conn === "Verbunden" && toggle && toggle.checked === false && !document.querySelector("#mod-next").disabled;
    }, { timeout: 8000 });
    await mod.page.waitForFunction(() => {
      const text = document.querySelector("#mod-players")?.textContent || "";
      return text.includes("Jörg") && text.includes("Maja");
    }, { timeout: 8000 });
    const restored = await mod.page.$$eval("#mod-order li", (els) => els.map((el) => el.dataset.name));
    assert(restored.join(",") === "Maja,Jörg", "round not restored " + restored.join(","));
    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "locked");

    await mod.page.evaluate(() => document.querySelector("#mod-next").dispatchEvent(new PointerEvent("pointerdown", {
      bubbles: true, cancelable: true, pointerId: 1, pointerType: "touch", isPrimary: true, button: 0,
    })));
    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "open" && !document.querySelector("#buzz").disabled);
    await maja.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "open");
    await jorg.page.evaluate(press);
    await mod.page.waitForFunction(() => document.querySelector("#mod-order li")?.dataset.name === "Jörg");
    const only = await mod.page.$$eval("#mod-order li", (els) => els.map((el) => el.dataset.name));
    assert(only.join(",") === "Jörg", "after reset Jörg should be alone, got " + only.join(","));

    const before = await jorg.page.evaluate(() => JSON.parse(localStorage.getItem("buzzer-v1")));
    assert(before.role === "player" && before.name === "Jörg" && before.pin === "4821" && before.active === true && before.clientId, "storage " + JSON.stringify(before));
    await jorg.page.reload({ waitUntil: "domcontentloaded" });
    await jorg.page.waitForFunction(() => document.querySelector("#view-player")?.classList.contains("active") && document.querySelector("#player-name")?.textContent === "Jörg");
    const homeActive = await jorg.page.$eval("#view-home", (el) => el.classList.contains("active"));
    assert(!homeActive, "reload should skip the home screen");
    await mod.page.waitForFunction(() => (document.querySelector("#mod-players")?.textContent || "").includes("Jörg"));

    await maja.page.evaluate(() => { window.__buzzer.log.length = 0; window.__buzzer.drop(); });
    await maja.page.waitForFunction(() => window.__buzzer.log.includes("offline") && window.__buzzer.log.includes("online"), { timeout: 8000 });
    await maja.page.waitForFunction(() => document.querySelector("#player-conn")?.textContent === "Verbunden");
    await mod.page.waitForFunction(() => (document.querySelector("#mod-players")?.textContent || "").includes("Maja"));

    const other = await newPhone(browser);
    pages.push(other.page);
    await other.page.goto(base, { waitUntil: "domcontentloaded" });
    await other.page.click("#go-mod");
    await other.page.type("#pin", "4821");
    await other.page.click("#setup-submit");
    await other.page.waitForFunction(() => (document.querySelector("#setup-error")?.textContent || "").includes("wird gerade verwendet"), { timeout: 8000 });
    const modStill = await mod.page.$eval("#mod-conn", (el) => el.textContent);
    assert(modStill === "Verbunden", "first moderator dropped");

    const loner = await newPhone(browser);
    pages.push(loner.page);
    await loner.page.goto(base, { waitUntil: "domcontentloaded" });
    await loner.page.click("#go-player");
    await loner.page.type("#pin", "905511");
    await loner.page.type("#name", "Tim");
    await loner.page.click("#setup-submit");
    await loner.page.waitForFunction(() => document.querySelector("#player-reveal")?.textContent === "Keine Spielleitung online", { timeout: 8000 });

    const offline = await newPhone(browser);
    pages.push(offline.page);
    await offline.page.goto(`http://127.0.0.1:${web.port}/`, { waitUntil: "domcontentloaded" });
    await offline.page.evaluate(() => navigator.serviceWorker.ready);
    await offline.page.setOfflineMode(true);
    await offline.page.reload({ waitUntil: "domcontentloaded" });
    await offline.page.waitForFunction(() => document.body.classList.contains("ready"), { timeout: 8000 });
    assert((await offline.page.$eval("#go-mod", (el) => el.textContent.trim())) === "Spielleitung", "offline shell");
    assert(await offline.page.$eval("#view-home", (el) => el.classList.contains("active")), "offline home not active");

    await shot(mod.page, "buzzer-mod");
    await shot(jorg.page, "buzzer-player");
    console.log("local flow ok");

    if (process.env.SKIP_PUBLIC !== "1") {
      const pub = `http://127.0.0.1:${web.port}/?debug=1`;
      const pin = String(100000 + Math.floor(Math.random() * 899999));
      const host = await newPhone(browser);
      const guest = await newPhone(browser);
      pages.push(host.page, guest.page);
      await host.page.goto(pub, { waitUntil: "domcontentloaded" });
      await host.page.click("#go-mod");
      await host.page.type("#pin", pin);
      await host.page.click("#setup-submit");
      await host.page.waitForFunction(() => document.querySelector("#mod-conn")?.textContent === "Verbunden" && !document.querySelector("#mod-next").disabled, { timeout: 15000 });
      await guest.page.goto(pub, { waitUntil: "domcontentloaded" });
      await guest.page.click("#go-player");
      await guest.page.type("#pin", pin);
      await guest.page.type("#name", "Ada");
      await guest.page.click("#setup-submit");
      await host.page.waitForFunction(() => (document.querySelector("#mod-players")?.textContent || "").includes("Ada"), { timeout: 12000 });
      await guest.page.waitForFunction(() => document.querySelector("#view-player")?.dataset.mode === "open", { timeout: 8000 });
      await guest.page.evaluate(press);
      await host.page.waitForFunction(() => document.querySelector("#mod-order li")?.dataset.name === "Ada", { timeout: 8000 });
      await guest.page.waitForFunction(() => document.querySelector("#player-reveal")?.textContent === "Du", { timeout: 8000 });
      await host.page.click("#mod-leave");
      console.log("public broker ok", pin);
    }
    console.log("ALL OK");
  } catch (err) {
    for (const [i, page] of pages.entries()) {
      try {
        await page.screenshot({ path: `/tmp/buzzer-fail-${i}.png` });
        const text = await page.evaluate(() => document.body.innerText);
        console.log("fail page", i, text.slice(0, 500));
      } catch {
        /* page may be closed */
      }
    }
    throw err;
  } finally {
    await browser.close();
    await broker.close();
    await web.close();
  }
}

const chrome = process.env.CHROME || "/usr/bin/google-chrome";
if (!existsSync(chrome)) {
  console.error("chrome missing");
  process.exit(1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
