// The page works in two ways:
// - replay: one recorded day, no server needed (this is the public demo);
// - live: the same page, served by the platform, with the aircraft of this minute.

import { SkyMap, decodeFlights, sunAt } from "./map.js";
import { hundred, lineChart, number } from "./charts.js";
import { startCrashDemo } from "./crash.js";

const $ = id => document.getElementById(id);
const json = async url => {
  const answer = await fetch(url);
  if (!answer.ok) throw new Error(`${url}: ${answer.status}`);
  return answer.json();
};
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const HOUR = 6; // one hour = 6 windows of 10 minutes
const clock = minute => `${String(Math.floor(minute / 60) % 24).padStart(2, "0")}:${String(Math.floor(minute % 60)).padStart(2, "0")}`;
const signed = value => (value > 0 ? "+" : value < 0 ? "\u2212" : "") + number(Math.abs(value));

const state = { mode: "replay", region: null, minute: calm.matches ? 14 * 60 : 6 * 60, playing: !calm.matches, live: null };
let results, flights, chart, day0;
const map = new SkyMap($("map"));
const introReplay = $("intro").textContent;
const INTRO_LIVE = "These are the aircraft in the air now, received from OpenSky through Kafka. Three programs, one per region, train the same model on their own traffic. Press a region to see its last 24 hours and its next hour.";

// ---------------------------------------------------------------- what is shown

// The total of all the regions. If one region is unknown, the total is unknown too, not smaller.
const sum = (regions, key) => regions[0][key].map((_, i) =>
  regions.some(r => r[key][i] == null) ? null : regions.reduce((total, r) => total + r[key][i], 0));

function regions() {
  return state.mode === "live" ? state.live.regions : results.replay.regions;
}

function selected() {
  const all = regions();
  const one = all.find(r => r.id === state.region);
  return one ?? { id: null, name: "All regions", actual: sum(all, "actual"), forecast: sum(all, "forecast") };
}

function select(id) {
  state.region = state.region === id ? null : id;
  const region = regions().find(r => r.id === state.region);
  map.focus(region?.box ?? null, calm.matches);
  document.querySelectorAll("#regions button").forEach(b => b.setAttribute("aria-pressed", String((b.dataset.id || null) === state.region)));
  if (region) document.querySelector(`#regions [data-id="${region.id}"]`)?.scrollIntoView({ block: "nearest", inline: "center" });
  drawChart();
  render();
}

function listRegions() {
  const all = [{ id: "", name: "All regions" }, ...regions()];
  $("regions").replaceChildren(...all.map(r => {
    const button = document.createElement("button");
    button.type = "button";
    button.dataset.id = r.id;
    button.textContent = r.name;
    button.setAttribute("aria-pressed", String((r.id || null) === state.region));
    button.onclick = () => select(r.id || null);
    return button;
  }));
  map.boxes = regions().map(r => r.box);
}

// ---------------------------------------------------------------- the forecast chart

function drawChart() {
  const r = selected(), last = r.actual.length - 1;
  const ticks = state.mode === "live"
    ? [0, 0.25, 0.5, 0.75, 1].map(f => [Math.round(f * last), clock(new Date((state.live.start + f * last * 600) * 1000).getUTCHours() * 60)])
    : [0, 3, 6, 9, 12, 15, 18, 21, 24].map(h => [Math.min(h * 6, 143), `${String(h).padStart(2, "0")}:00`]);
  chart = lineChart($("forecast"), {
    ticks, height: 190, unit: "aircraft in the air",
    series: [
      { values: r.actual, className: "soon" },
      { values: r.actual, className: "real" },
      { values: r.forecast, className: "model" },
    ],
  });
  const paths = $("forecast").querySelectorAll(".line");
  chart.real = paths[1]; chart.model = paths[2];
  const defs = chart.make("defs");
  defs.innerHTML = '<clipPath id="past"><rect y="0" height="400" x="0"/></clipPath><clipPath id="nextHour"><rect y="0" height="400" x="0"/></clipPath>';
  chart.real.setAttribute("clip-path", "url(#past)");
  chart.model.setAttribute("clip-path", "url(#nextHour)");
  chart.now = chart.make("line", { class: "now", y1: chart.high, y2: chart.height - chart.low });
  chart.nowDot = chart.make("circle", { class: "dot real", r: 5 });
  chart.modelDot = chart.make("circle", { class: "dot model", r: 5 });
  $("chart-title").textContent = r.name;
  const slider = $("forecast");
  slider.setAttribute("aria-valuemax", last);
}

const at = (values, i) => {
  const a = Math.max(0, Math.min(values.length - 1, Math.floor(i))), b = Math.min(values.length - 1, a + 1);
  if (values[a] == null) return values[b];
  return values[b] == null ? values[a] : values[a] + (values[b] - values[a]) * (i - a);
};

function render() {
  if (!chart) return;
  const r = selected(), live = state.mode === "live";
  const i = live ? r.actual.length - 1 - HOUR : state.minute / 10 - 0.5; // a window is drawn at its middle
  const now = at(r.actual, i), next = at(r.forecast, i + HOUR), real = live ? null : at(r.actual, i + HOUR);
  const X = Math.max(chart.left, chart.x(i)), end = Math.min(chart.width - chart.right, chart.x(i + HOUR));
  $("past").firstChild.setAttribute("width", X);
  $("nextHour").firstChild.setAttribute("width", end);
  chart.now.setAttribute("x1", X); chart.now.setAttribute("x2", X);
  chart.nowDot.setAttribute("cx", X); chart.nowDot.setAttribute("cy", chart.y(now ?? 0));
  const hasNext = next != null && (live || i + HOUR <= r.actual.length - 1);
  chart.modelDot.style.display = hasNext ? "" : "none";
  if (hasNext) { chart.modelDot.setAttribute("cx", end); chart.modelDot.setAttribute("cy", chart.y(next)); }

  const minute = live ? (liveNow() / 6e4) % 1440 : state.minute;
  $("now-label").textContent = live && !state.region ? "In our 3 regions now" : "In the air now";
  $("clock").textContent = clock(minute);
  $("count-now").textContent = now == null ? "\u2013" : number(now);
  $("count-next").textContent = hasNext ? number(next) : "\u2013";
  $("next-label").textContent = `Forecast for ${clock((minute + 60) % 1440)}`;
  $("count-real").textContent = hasNext && real != null ? signed(next - real) : "\u2013";
  $("forecast").setAttribute("aria-valuenow", Math.round(i));
  $("forecast").setAttribute("aria-valuetext", `${clock(minute)} UTC, ${number(now ?? 0)} aircraft`);
}

// ---------------------------------------------------------------- the map

function drawMap() {
  if (state.mode === "live") {
    const { aircraft, received } = state.live, seconds = Math.min(600, (liveNow() - received) / 1000);
    map.draw(sunAt(new Date(liveNow())), plane => {
      for (const [lat, lon, heading, speed] of aircraft) { // speed in km/h: continue in a straight line
        const move = s => {
          const km = speed / 3600 * s, a = heading * Math.PI / 180, la = lat + km * Math.cos(a) / 111.2;
          return [lon + km * Math.sin(a) / (111.2 * Math.max(0.1, Math.cos(lat * Math.PI / 180))), la];
        };
        plane(...move(seconds - 240), ...move(seconds));
      }
    });
    return;
  }
  const time = new Date(day0 + state.minute * 6e4);
  map.draw(sunAt(time), plane => {
    if (!flights) return;
    const f = Math.max(0, Math.min(142.999, state.minute / 10 - 0.5)), frame = Math.floor(f), t = f - frame, back = Math.max(0, t - 0.45);
    const { lat, lon } = flights;
    for (const p of flights.frames[frame]) {
      const a = lat[p], da = lat[p + 1] - a, o = lon[p];
      let d = lon[p + 1] - o;
      if (d > 180) d -= 360; else if (d < -180) d += 360;
      plane(o + d * back, a + da * back, o + d * t, a + da * t);
    }
  });
}
map.redraw = () => { drawMap(); if (results) { drawChart(); render(); } };

let before = 0, visible = true;
new IntersectionObserver(([entry]) => { visible = entry.isIntersecting; }).observe($("map"));
function tick(time) {
  const seconds = Math.min(0.1, (time - before) / 1000);
  before = time;
  const camera = map.view && map.step();
  if (visible && (state.playing || camera || state.dirty || (state.mode === "live" && time - (state.drawn ?? 0) > 1000))) {
    if (state.playing && state.mode === "replay") state.minute = (state.minute + seconds * 24) % 1440;
    state.dirty = false;
    state.drawn = time;
    drawMap();
    render();
  }
  requestAnimationFrame(tick);
}

// ---------------------------------------------------------------- controls

function play(on) {
  state.playing = on;
  $("play").setAttribute("aria-label", on ? "Pause" : "Play");
  $("play").dataset.playing = on;
}
$("play").onclick = () => play(!state.playing);

function goTo(event) {
  if (state.mode === "live") return;
  const box = $("forecast").getBoundingClientRect();
  const share = (event.clientX - box.left - chart.left) / (chart.width - chart.left - chart.right);
  state.minute = Math.max(5, Math.min(1434, (share * 143 + 0.5) * 10));
  state.dirty = true;
}
$("forecast").addEventListener("pointerdown", event => { play(false); $("forecast").setPointerCapture(event.pointerId); goTo(event); });
$("forecast").addEventListener("pointermove", event => { if (event.buttons) goTo(event); });
$("forecast").addEventListener("keydown", event => {
  const step = { ArrowLeft: -10, ArrowRight: 10, PageDown: -60, PageUp: 60 }[event.key];
  if (!step || state.mode === "live") return;
  event.preventDefault();
  play(false);
  state.minute = (state.minute + step + 1440) % 1440;
  state.dirty = true;
});
$("map").addEventListener("click", event => {
  const box = $("map").getBoundingClientRect(), i = map.regionAt(event.clientX - box.left, event.clientY - box.top);
  if (i >= 0) select(regions()[i].id); else if (state.region) select(state.region);
});

// ---------------------------------------------------------------- live mode

const liveNow = () => Date.now() + state.live.late;

async function refreshLive() {
  const live = await json("api/live");
  live.received = live.time * 1000;
  // The data cannot come from the future: if it does, the clock of this computer is late.
  live.late = Math.max(0, live.received - Date.now());
  state.live = live;
}
function setMode(mode) {
  state.mode = mode;
  state.region = null;
  document.body.dataset.mode = mode;
  $("intro").textContent = mode === "live" ? INTRO_LIVE : introReplay;
  document.querySelectorAll("#mode button").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.mode === mode)));
  map.focus(null, true);
  listRegions();
  drawChart();
  state.dirty = true;
}
async function offerLive() {
  try { await refreshLive(); } catch { return; } // no server: the public demo
  $("mode").hidden = false;
  document.querySelectorAll("#mode button").forEach(b => { b.onclick = () => setMode(b.dataset.mode); });
  new EventSource("api/stream").addEventListener("snapshot", async () => {
    await refreshLive();
    if (state.mode === "live") { drawChart(); state.dirty = true; }
  });
  setMode("live");
}

// ---------------------------------------------------------------- the results lower on the page

function fillNumbers() {
  document.querySelectorAll("[data-n]").forEach(node => {
    const value = node.dataset.n.split(".").reduce((part, key) => part?.[key], results);
    if (typeof value === "number") node.textContent = value.toFixed(+(node.dataset.d ?? 1));
  });
}

function drawResults() {
  const mean = results.test.mean;
  const rows = [
    ["Guess: the same as now", "same_as_now"],
    ["Guess: the same as yesterday", "same_as_yesterday"],
    ["Guess: the usual change", "usual_change"],
    ["Our shared model", "shared", true],
    ["Shared, then adapted", "adapted", true],
    ["Each region alone", "alone"],
    ["Bigger model, all flights in one place", "trees_together"],
  ];
  const lines = $("hundreds");
  lines.replaceChildren(...rows.map(([name, key, ours]) => {
    const item = document.createElement("li"), title = document.createElement("span"), value = document.createElement("b");
    const planes = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    if (ours) item.className = "ours";
    planes.setAttribute("aria-hidden", "true");
    title.textContent = name;
    value.textContent = `${mean[key].toFixed(1)}%`;
    item.append(title, value, planes);
    return item;
  }));
  lines.querySelectorAll("svg").forEach((svg, i) => hundred(svg, mean[rows[i][1]]));

  const list = $("per-region");
  list.replaceChildren(...results.test.regions.map(r => {
    const tr = document.createElement("tr");
    for (const text of [r.name, number(r.traffic), `${r.best_rule.toFixed(1)}%`, `${r.adapted.toFixed(1)}%`]) {
      const td = document.createElement("td");
      td.textContent = text;
      tr.append(td);
    }
    if (r.adapted < r.best_rule) tr.lastChild.className = "win";
    return tr;
  }));

  const { days, regions: learners } = results.new_region, who = learners[$("learner").value];
  const wide = innerWidth >= 1000;
  lineChart($("learning"), {
    height: wide ? 520 : 320, percent: true, unit: "forecast error",
    ticks: days.map((d, i) => [i, d === 1 ? "1 day of data" : `${d} days`]), between: [who.alone, who.adapted],
    series: [
      { values: who.usual_change, className: "rule", label: "simple guess", labelAt: days.length - 1, anchor: "end", dy: -12 },
      { values: who.alone, className: "real", dots: true, label: "alone", labelAt: 0, anchor: "start", dx: 14, dy: 4 },
      { values: who.adapted, className: "model", dots: true, label: "with help from the others", labelAt: 0, anchor: "start", dy: 34 },
    ],
  });

  const hours = [0, 6, 12, 18, 24].map(h => [Math.min(h * 6, 143), `${String(h).padStart(2, "0")}:00`]);
  const seen = results.broken_day.broken;
  lineChart($("broken"), {
    height: wide ? 380 : 260, top: 16000, unit: "aircraft seen in the world", ticks: hours, between: [seen, seen.map(() => 0)],
    series: [
      { values: results.broken_day.normal, className: "before", label: "17 December", labelAt: 112, dy: -12 },
      { values: seen, className: "inside", label: "18 December", labelAt: 100, dy: 48 },
    ],
  });
  $("broken").querySelector(".gain").setAttribute("class", "seen");
}

// ---------------------------------------------------------------- start

(async () => {
  let land;
  [results, land] = await Promise.all([json("data/results.json"), json("data/land.json")]);
  day0 = Date.parse(results.replay.date + "T00:00:00Z");
  map.setLand(land);
  fillNumbers();
  listRegions();
  drawChart();
  $("learner").replaceChildren(...Object.entries(results.new_region.regions).map(([id, r]) => new Option(r.name, id)).reverse());
  $("learner").value = "average";
  $("learner").onchange = drawResults;
  drawResults();
  new ResizeObserver(drawResults).observe($("learning").parentElement);
  startCrashDemo($("crash"));
  play(state.playing);
  state.dirty = true;
  requestAnimationFrame(tick);
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { map.look(); state.dirty = true; });
  new MutationObserver(() => { map.look(); state.dirty = true; }).observe(document.documentElement, { attributeFilter: ["data-theme"] });
  offerLive();
  const answer = await fetch("data/flights.bin");
  flights = decodeFlights(await answer.arrayBuffer());
  $("loading").hidden = true;
  state.dirty = true;
})().catch(error => {
  $("loading").textContent = `The data could not be loaded (${error.message}).`;
});
