// Small SVG charts, written by hand: no library to learn, and every line can be explained.

const NS = "http://www.w3.org/2000/svg";
const make = (parent, name, attributes = {}, text) => {
  const node = document.createElementNS(NS, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text != null) node.textContent = text;
  parent.append(node);
  return node;
};
export const number = value => Math.round(value).toLocaleString("en-GB");

function niceTop(value) {
  const unit = 10 ** Math.floor(Math.log10(value));
  return [1, 1.2, 1.6, 2, 2.4, 3, 4, 5, 6, 8, 10].map(m => m * unit).find(top => top >= value);
}

const line = (values, x, y) => {
  let path = "", pen = false;
  values.forEach((value, i) => {
    if (value == null || Number.isNaN(value)) { pen = false; return; }
    path += `${pen ? "L" : "M"}${x(i).toFixed(1)} ${y(value).toFixed(1)}`;
    pen = true;
  });
  return path;
};

/** series: [{ values, className, label, labelAt, dots }]; ticks: [[index, text]] */
export function lineChart(svg, { series, ticks, unit = "", height = 260, top, percent, between, floor = 28 }) {
  const width = svg.clientWidth || 600, left = 46, right = 14, high = 14, low = floor;
  svg.replaceChildren();
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("height", height);
  const count = Math.max(...series.map(s => s.values.length));
  const max = top ?? niceTop(Math.max(1, ...series.flatMap(s => s.values.filter(v => v != null))) * 1.04);
  const x = i => left + i / (count - 1) * (width - left - right);
  const y = v => high + (1 - v / max) * (height - high - low);
  for (let i = 0; i <= 2; i++) {
    const value = max * i / 2;
    make(svg, "line", { x1: left, x2: width - right, y1: y(value), y2: y(value), class: "grid" });
    make(svg, "text", { x: left - 8, y: y(value) + 4, "text-anchor": "end", class: "tick" }, number(value) + (percent ? "%" : ""));
  }
  const step = width < 520 ? 2 : 1;
  ticks.forEach(([i, text], n) => {
    if (n % step === 0) make(svg, "text", { x: x(i), y: height - 8, "text-anchor": i === 0 ? "start" : i === count - 1 ? "end" : "middle", class: "tick" }, text);
  });
  if (unit) make(svg, "text", { x: left + 6, y: high + 12, class: "tick" }, unit);
  if (between) { // the surface between two lines
    const [above, below] = between.map(values => values.map((v, i) => `${x(i).toFixed(1)} ${y(v).toFixed(1)}`));
    make(svg, "path", { d: `M${above.join("L")}L${below.reverse().join("L")}Z`, class: "gain" });
  }
  for (const s of series) {
    make(svg, "path", { d: line(s.values, x, y), class: "line " + s.className });
    if (s.dots) s.values.forEach((v, i) => v != null && make(svg, "circle", { cx: x(i), cy: y(v), r: 4, class: "dot " + s.className }));
    if (s.label) {
      const i = s.labelAt ?? s.values.length - 1;
      make(svg, "text", { x: x(i) + (s.dx ?? 0), y: y(s.values[i]) + (s.dy ?? -12), "text-anchor": s.anchor ?? "middle", class: "label " + s.className }, s.label);
    }
  }
  return { x, y, max, left, right, high, low, width, height, make: (name, attributes, text) => make(svg, name, attributes, text) };
}

/** One line of 100 aircraft. The wrong ones have turned. */
export function hundred(svg, wrong) {
  const width = svg.clientWidth || 600, step = width / 100, lean = Math.min(3, step * 0.35), turned = Math.round(wrong);
  const strokes = (from, to, side) => Array.from({ length: to - from }, (_, i) => {
    const x = (from + i + 0.5) * step;
    return `M${(x - side * lean).toFixed(1)} 22L${(x + side * lean).toFixed(1)} 4`;
  }).join("");
  svg.replaceChildren();
  svg.setAttribute("viewBox", `0 0 ${width} 26`);
  make(svg, "path", { d: strokes(0, turned, -1), class: "wrong" });
  make(svg, "path", { d: strokes(turned, 100, 1), class: "right" });
}
