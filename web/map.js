// The world map: day side light, night side dark, one short stroke per aircraft.
// The projection is the simplest one: a grid of latitudes and longitudes, narrowed to look natural
// at 35 degrees. The regions are rectangles, on the map as in the program.

const RAD = Math.PI / 180, NARROW = Math.cos(35 * RAD);
const STEPS = 20; // positions are stored in 1/20 of a degree
const RULER = 28; // height of the hours along the top, in pixels
const NORTH = 71, SOUTH = -46; // where the regions are

export function decodeFlights(buffer) {
  // [first frame, number of frames, latitude, longitude] then the small moves between two frames
  const view = new DataView(buffer), lat = [], lon = [], frames = Array.from({ length: 144 }, () => []);
  for (let p = 0; p < buffer.byteLength;) {
    const start = view.getUint8(p), n = view.getUint8(p + 1);
    let a = view.getInt16(p + 2, true), o = view.getInt16(p + 4, true);
    p += 6;
    for (let i = 0; i < n; i++) {
      if (i) { a += view.getInt8(p); o += view.getInt8(p + 1); p += 2; }
      if (i < n - 1) frames[start + i].push(lat.length);
      lat.push(a / STEPS); lon.push(o / STEPS);
    }
  }
  return { lat: Float32Array.from(lat), lon: Float32Array.from(lon), frames };
}

export function sunAt(date) {
  const day = (date - Date.UTC(date.getUTCFullYear(), 0, 1)) / 864e5;
  const g = 2 * Math.PI * (day - 80) / 365.25;
  const minutes = 9.87 * Math.sin(2 * g) - 7.53 * Math.cos(g) - 1.5 * Math.sin(g); // equation of time
  const hours = date.getUTCHours() + date.getUTCMinutes() / 60 + date.getUTCSeconds() / 3600;
  return { lat: 23.44 * Math.sin(g), lon: 180 - (hours + minutes / 60) * 15 };
}

export class SkyMap {
  constructor(canvas) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.goal = this.view = null;
    this.box = null;
    this.look();
    new ResizeObserver(() => { this.resize(); this.redraw?.(); }).observe(canvas);
    this.resize();
  }

  look() {
    const css = getComputedStyle(this.canvas);
    this.font = css.fontFamily;
    this.colors = Object.fromEntries(["day-sea", "day-land", "night-sea", "night-land", "day-plane", "night-plane", "forecast"]
      .map(name => [name, css.getPropertyValue("--" + name).trim()]));
  }

  resize() {
    const { clientWidth: w, clientHeight: h } = this.canvas, dpr = Math.min(devicePixelRatio || 1, 2);
    if (!w || !h) return;
    Object.assign(this, { w, h, dpr });
    this.canvas.width = w * dpr; this.canvas.height = h * dpr;
    this.goal = this.frameFor(this.box);
    this.view = { ...this.goal };
  }

  setLand(rings) {
    this.land = new Path2D();
    for (const ring of rings) {
      for (let i = 0; i < ring.length; i += 2) this.land[i ? "lineTo" : "moveTo"](ring[i] * NARROW, -ring[i + 1]);
      this.land.closePath();
    }
  }

  // What the camera must show: x and y of the centre, and k = pixels per degree of latitude.
  frameFor(box) {
    const { w, h } = this;
    if (!box) {
      const k = Math.max(w / (360 * NARROW), (h - RULER) / (NORTH - SOUTH));
      const y = (h / 2 - RULER) / k - NORTH, half = 180 * NARROW - w / k / 2;
      return { x: Math.max(-half, Math.min(half, 8)), y, k };
    }
    const [south, north, west, east] = box;
    const k = Math.min(w / ((east - west) * NARROW), h / (north - south)) * 0.5;
    return { x: (west + east) / 2 * NARROW, y: -(south + north) / 2, k: Math.min(k, w / 38) };
  }

  focus(box, instantly) {
    this.box = box;
    this.goal = this.frameFor(box);
    if (instantly) this.view = { ...this.goal };
  }

  // Move the camera a little towards its goal. Returns true while it moves.
  step() {
    let moving = false;
    for (const key of ["x", "y", "k"]) {
      const gap = this.goal[key] - this.view[key];
      if (Math.abs(gap) > (key === "k" ? this.goal.k * 1e-3 : 0.05)) moving = true;
      this.view[key] += gap * 0.12;
    }
    return moving;
  }

  nightPath(sun, altitude) {
    const sinD = Math.sin(sun.lat * RAD), cosD = Math.cos(sun.lat * RAD), s = Math.sin(altitude * RAD);
    if (Math.abs(sinD) <= Math.abs(s) + 0.02 && altitude) return null; // near the equinox: keep only the main line
    const path = new Path2D(), pole = sinD < 0 ? 90 : -90;
    for (let lon = -180; lon <= 180; lon += 3) {
      const b = cosD * Math.cos((lon - sun.lon) * RAD);
      let dark = pole, light = -pole;
      for (let i = 0; i < 16; i++) {
        const mid = (dark + light) / 2;
        if (sinD * Math.sin(mid * RAD) + b * Math.cos(mid * RAD) < s) dark = mid; else light = mid;
      }
      path[lon === -180 ? "moveTo" : "lineTo"](lon * NARROW, -dark);
    }
    path.lineTo(180 * NARROW, -pole);
    path.lineTo(-180 * NARROW, -pole);
    path.closePath();
    return path;
  }

  draw(sun, eachPlane) {
    const { ctx, view: v, w, h, dpr, colors: c } = this;
    if (!v) return;
    const k = v.k, ox = w / 2 - v.x * k, oy = h / 2 - v.y * k;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.globalAlpha = 1;
    ctx.fillStyle = c["day-sea"];
    ctx.fillRect(0, 0, w, h);
    ctx.setTransform(k * dpr, 0, 0, k * dpr, ox * dpr, oy * dpr);
    if (this.land) { ctx.fillStyle = c["day-land"]; ctx.fill(this.land); }
    // Three steps from sunset to full night.
    for (const [altitude, alpha] of [[0, 0.45], [-6, 0.6], [-12, 1]]) {
      const night = this.nightPath(sun, altitude);
      if (!night) continue;
      ctx.save();
      ctx.clip(night);
      ctx.globalAlpha = alpha;
      ctx.fillStyle = c["night-sea"]; ctx.fillRect(-200, -90, 400, 180);
      if (this.land) { ctx.fillStyle = c["night-land"]; ctx.fill(this.land); }
      ctx.restore();
    }

    const sinD = Math.sin(sun.lat * RAD), cosD = Math.cos(sun.lat * RAD), limit = Math.sin(-4 * RAD);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.meridians(sun, k, ox);

    const day = new Path2D(), night = new Path2D();
    eachPlane((lon, lat, lon2, lat2) => { // from its last place to where it is now
      const x2 = lon2 * NARROW * k + ox, y2 = oy - lat2 * k;
      if (x2 < -20 || y2 < -20 || x2 > w + 20 || y2 > h + 20) return;
      const a = lat2 * RAD;
      const dark = sinD * Math.sin(a) + cosD * Math.cos(a) * Math.cos((lon2 - sun.lon) * RAD) < limit;
      const path = dark ? night : day;
      path.moveTo(lon * NARROW * k + ox, oy - lat * k);
      path.lineTo(x2, y2);
    });
    ctx.lineCap = "butt"; // round ends are twice as slow for 10,000 strokes
    ctx.lineWidth = Math.max(1.1, Math.min(2.6, 1.2 * Math.sqrt(k / 4)));
    ctx.strokeStyle = c["day-plane"]; ctx.stroke(day);
    ctx.strokeStyle = c["night-plane"]; ctx.stroke(night);

    ctx.strokeStyle = "#ff3d9a"; // readable on the day side and on the night side
    if (!this.box) { ctx.globalAlpha = 0.8; ctx.lineWidth = 1; for (const box of this.boxes ?? []) this.outline(box, k, ox, oy); }
    else { ctx.lineWidth = 2; this.outline(this.box, k, ox, oy); }
    ctx.globalAlpha = 1;
    this.hours(sun, k, ox);
  }

  // The Earth turns 15 degrees every hour, so the map is also a clock: one line per hour of the day.
  eachHour(sun, k, ox, use) {
    const noon = (sun.lon + 540) % 360 - 180;
    for (let i = -24; i <= 24; i++) {
      const x = (noon + i * 15) * NARROW * k + ox;
      if (x > -40 && x < this.w + 40) use(x, ((12 + i) % 24 + 24) % 24);
    }
  }

  meridians(sun, k, ox) {
    this.ctx.globalAlpha = 0.16;
    this.ctx.fillStyle = "#7f9a91";
    this.eachHour(sun, k, ox, x => this.ctx.fillRect(x, 0, 1, this.h));
    this.ctx.globalAlpha = 1;
  }

  // The local solar time, written along the top.
  hours(sun, k, ox) {
    const { ctx } = this, gap = 15 * NARROW * k, every = gap < 34 ? 3 : gap < 50 ? 2 : 1;
    ctx.fillStyle = this.colors["night-sea"];
    ctx.fillRect(0, 0, this.w, RULER);
    ctx.font = `13px ${this.font}`;
    ctx.textAlign = "center";
    this.eachHour(sun, k, ox, (x, hour) => {
      if (hour % every) return;
      ctx.fillStyle = hour === 12 ? this.colors["night-plane"] : hour > 6 && hour < 18 ? "#f3f8f5" : "#a3bcb4";
      ctx.fillText(hour === 12 ? "noon" : hour === 0 ? "midnight" : `${hour}h`, x, 19);
    });
  }

  outline([south, north, west, east], k, ox, oy) {
    this.ctx.strokeRect(west * NARROW * k + ox, oy - north * k, (east - west) * NARROW * k, (north - south) * k);
  }

  // Which region is under the mouse?
  regionAt(px, py) {
    const { k, x, y } = this.view, lon = ((px - this.w / 2) / k + x) / NARROW, lat = -((py - this.h / 2) / k + y);
    return (this.boxes ?? []).findIndex(([south, north, west, east]) => lat >= south && lat < north && lon >= west && lon < east);
  }
}
