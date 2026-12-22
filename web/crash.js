// A small simulation of the filter and its Kafka topic, to show why the reading position matters.
// It follows the same rules as run_batches() in src/common/kafka_io.py.

const NS = "http://www.w3.org/2000/svg", BATCH = 6, STEP = 11;

export function startCrashDemo(root) {
  const $ = name => root.querySelector(name), svg = $("#log"), button = $("button"), old = $("input");
  const log = []; // each message: "waiting", "read" or "lost"
  let position = 0, batch = [], down = 0, time = 0, nextSend = 0, nextWork = 0, visible = false, last = 0;
  const paths = Object.fromEntries(["read", "waiting", "lost"].map(name => {
    const path = document.createElementNS(NS, "path");
    path.setAttribute("class", name);
    svg.append(path);
    return [name, path];
  }));
  const saved = document.createElementNS(NS, "path"), text = document.createElementNS(NS, "text");
  saved.setAttribute("class", "saved");
  text.textContent = "saved position";
  svg.append(saved, text);
  const say = message => { if ($("#story").textContent !== message) $("#story").textContent = message; };

  function work() {
    if (batch.length === 0) {
      while (batch.length < BATCH && position + batch.length < log.length) batch.push(position + batch.length);
      if (old.checked) position += batch.length; // the old way: the position is saved before the work
    }
    if (batch.length === 0) return;
    log[batch.shift()] = "read";
    if (!old.checked && batch.length === 0) { // the new way: only when the whole batch is finished
      while (log[position] === "read") position++;
    }
  }

  function advance(seconds) {
    time += seconds;
    if (time > nextSend) { log.push("waiting"); nextSend = time + 0.16; }
    if (down > 0) {
      down -= seconds * 2; // shown two times faster than in reality
      button.textContent = `Starts again in ${Math.max(0, Math.ceil(down))} s`;
      if (down <= 0) { button.disabled = false; button.textContent = "Crash the filter"; }
    } else if (time > nextWork) {
      work();
      nextWork = time + (log.length - position > BATCH * 2 ? 0.035 : 0.13);
    }
    const waiting = log.length - position, lost = log.filter(m => m === "lost").length;
    if (down > 0) say("The filter is down. The producer continues, and Kafka keeps every message.");
    else if (waiting > BATCH * 3) say("The filter is back. It starts from the saved position and catches up.");
    else if (lost) say(`Messages never counted: ${lost}. Their position was saved, but the work was not done.`);
    else say("The filter reads the messages in small groups and saves its position after each group.");
  }

  function crash() {
    if (old.checked) for (const i of batch) log[i] = "lost"; // the position is already after them
    // The new way: the saved position did not move, so the unfinished group is read again, and counted once.
    batch = [];
    down = 10;
    button.disabled = true;
  }

  function draw() {
    const width = svg.clientWidth || 600, room = Math.floor(width / STEP), first = Math.max(0, log.length - room);
    svg.setAttribute("viewBox", `0 0 ${width} 96`);
    const d = { read: "", waiting: "", lost: "" };
    for (let i = first; i < log.length; i++) {
      const x = (i - first + 0.5) * STEP;
      d[log[i]] += `M${x - 3} 52L${x + 3} 22`;
    }
    for (const name in d) paths[name].setAttribute("d", d[name]);
    const x = Math.max(4, Math.min(width - 4, (position - first) * STEP));
    saved.setAttribute("d", `M${x} 58l7 12h-14z`);
    text.setAttribute("x", Math.max(0, Math.min(width - 100, x - 48)));
    text.setAttribute("y", 88);
    const lost = log.filter(m => m === "lost").length;
    $("#sent").textContent = log.length;
    $("#counted").textContent = log.filter(m => m === "read").length;
    $("#lost").textContent = lost;
    $("#lost").classList.toggle("bad", lost > 0);
  }

  function frame(now) {
    const seconds = Math.min(0.05, (now - last) / 1000);
    last = now;
    if (visible) { advance(seconds); draw(); }
    requestAnimationFrame(frame);
  }
  button.onclick = crash;
  old.onchange = () => { log.length = 0; position = 0; batch = []; };
  for (let i = 0; i < 500; i++) advance(0.05);
  draw();
  new IntersectionObserver(([entry]) => { visible = entry.isIntersecting; }).observe(root);
  requestAnimationFrame(frame);
}
