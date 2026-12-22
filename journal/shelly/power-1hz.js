// Paste as ONE new script on a Shelly with scripting and MQTT enabled.
// Change only these settings. No broker credentials belong in this file.
let METER = "m01";    // unique alias, letters/digits/_/- only
let MODE = "raw";     // "raw", "batch", or "both" for a short parity test
let CHANNEL = 0;      // 0/1/2 = A/B/C, -1 = total on em:0 only
let SOURCE = "auto";  // or "em1", "em", "switch", "pm1"

let TOPIC = "research/power/v1/" + METER + "/";
let WIDTH = 600;
let component = "";
let field = "";
let last = 0;
let start = 0;
let used = 0;
let body = "";
let invalid = 0;
let skipped = 0;
let unqueued = 0;
let healthAt = 0;
let waiting = false;

// Resolve once. Never mix sources if the selected component disappears.
function selectSource() {
  let options = ["em1", "em", "switch", "pm1"];
  for (let i = 0; i < options.length; i++) {
    let kind = options[i];
    if (SOURCE !== "auto" && SOURCE !== kind) continue;
    if (CHANNEL === -1 && kind !== "em") continue;
    component = kind + ":" + CHANNEL;
    field = "apower";
    if (kind === "em1") field = "act_power";
    if (kind === "em") {
      component = "em:0";
      field = "total_act_power";
      if (CHANNEL === 0) field = "a_act_power";
      if (CHANNEL === 1) field = "b_act_power";
      if (CHANNEL === 2) field = "c_act_power";
    }
    let status = Shelly.getComponentStatus(component);
    if (status !== null && typeof status[field] !== "undefined") return true;
  }
  return false;
}

function readWatts() {
  let status = Shelly.getComponentStatus(component);
  if (status === null) return null;
  let p = status[field];
  if (typeof p !== "number" || !(p >= -1000000 && p <= 1000000)) return null;
  return Math.round(p * 10) / 10;
}

function send(kind, payload) {
  if (!MQTT.isConnected() || !MQTT.publish(TOPIC + kind, payload, 1, false)) {
    unqueued++;
    if (unqueued === 1 || kind === "batch") print("Not queued:", kind, unqueued);
  }
}

// A string avoids a large array of JS objects on the device.
function header(kind, t) {
  return '{"v":1,"meter":' + JSON.stringify(METER) +
    ',"src":"' + component + "." + field + '","mode":"' + kind +
    '","t0_s":' + JSON.stringify(t) + ',"dt_s":1,"window_s":600,"p_w":[';
}

// Encode unobserved seconds as JSON null, including a partial first window.
function pad(n) {
  let block = "null,";
  let result = "";
  while (n > 0) {
    if (n % 2 === 1) result += block;
    n = Math.floor(n / 2);
    if (n > 0) block += block;
  }
  return result;
}

function append(t, value) {
  let base = t - t % WIDTH;
  if (start !== base) {
    if (used > 0) {
      if (used < WIDTH) body += "," + pad(WIDTH - used - 1) + "null";
      send("batch", body + "]}");
    }
    start = base;
    body = header("batch", base);
    used = 0;
  }
  if (used > 0) body += ",";
  if (t > base + used) body += pad(t - base - used);
  body += value;
  used = t - base + 1;
}

function health(t, sys) {
  let s = null;
  if (typeof Shelly.getCurrentScriptId === "function") {
    s = Shelly.getComponentStatus("script:" + Shelly.getCurrentScriptId());
  }
  let info = {
    v: 1, meter: METER, src: component + "." + field, mode: MODE, t_s: t,
    uptime_s: sys.uptime, ram_free: sys.ram_free, invalid: invalid,
    skipped: skipped, unqueued: unqueued, buffer_chars: body.length
  };
  if (s !== null) {
    info.mem_used = s.mem_used;
    info.mem_free = s.mem_free;
    if (typeof s.cpu === "number") info.cpu = s.cpu;
  }
  send("health", JSON.stringify(info));
}

function tick() {
  let sys = Shelly.getComponentStatus("sys");
  if (sys === null || typeof sys.unixtime !== "number" || sys.unixtime < 1704067200) {
    if (!waiting) print("Waiting for time sync");
    waiting = true;
    return;
  }
  let t = Math.floor(sys.unixtime);
  if (t < last && !waiting) {
    print("Clock moved backwards. Waiting for", last + 1);
    waiting = true;
  }
  if (t <= last) return;
  waiting = false;
  if (last > 0) skipped += t - last - 1;
  last = t;
  let p = readWatts();
  if (p === null) invalid++;
  let value = JSON.stringify(p);
  if (MODE !== "batch") send("raw", header("raw", t) + value + "]}");
  if (MODE !== "raw") append(t, value);
  if (t >= healthAt) {
    health(t, sys);
    healthAt = t + 60;
  }
}

function main() {
  let allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
  if (typeof METER !== "string" || METER.length < 1 || METER.length > 48) {
    print("Check METER");
    return;
  }
  for (let i = 0; i < METER.length; i++) {
    if (allowed.indexOf(METER[i]) < 0) {
      print("Use only letters, digits, _ and - for METER");
      return;
    }
  }
  if (MODE !== "raw" && MODE !== "batch" && MODE !== "both") {
    print("Check MODE");
    return;
  }
  if (CHANNEL !== -1 && CHANNEL !== 0 && CHANNEL !== 1 && CHANNEL !== 2) {
    print("Check CHANNEL");
    return;
  }
  if (!selectSource()) {
    print("No matching active-power component. Check Shelly.GetStatus, SOURCE and CHANNEL.");
    return;
  }
  print(TOPIC, MODE, component + "." + field, "W");
  // Poll the UTC clock more often than we read power, to avoid timer drift.
  Timer.set(400, true, tick);
  tick();
}
main();
