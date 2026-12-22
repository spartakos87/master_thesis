// Run with Node. Tests the actual device script with stubbed Shelly APIs.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const code = fs.readFileSync(path.join(__dirname, "power-1hz.js"), "utf8");
const epoch = 1800000000; // divisible by 600

function device(mode, source = {"em1:0": {act_power: 0}}, channel = 0) {
  let timer;
  const packets = [];
  const sys = {unixtime: null, uptime: 15, ram_free: 210000};
  const mqtt = {
    online: true,
    isConnected() {return this.online;},
    publish(topic, payload, qos, retained) {
      assert.equal(qos, 1);
      assert.equal(retained, false);
      const data = JSON.parse(payload);
      assert.ok(topic.startsWith("research/power/v1/m01/"));
      assert.equal(data.meter, "m01");
      assert.equal(data.v, 1);
      packets.push({topic, data});
      return true;
    }
  };
  const ctx = {
    MQTT: mqtt, print() {},
    Timer: {set(ms, repeat, cb) {
      assert.ok(ms < 1000 && repeat && !timer);
      timer = cb;
    }},
    Shelly: {
      getCurrentScriptId() {return 1;},
      getComponentStatus(key) {
        if (key === "sys") return sys;
        if (key === "script:1") return {mem_used: 1340, mem_free: 5000, cpu: 1.5};
        return source[key] ?? null;
      },
    },
  };
  vm.runInNewContext(code.replace('MODE = "raw"', 'MODE = "' + mode + '"')
                         .replace("CHANNEL = 0;", "CHANNEL = " + channel + ";"), ctx);
  assert.equal(packets.length, 0); // refuses an unsynchronised clock
  return {
    timer, packets, mqtt,
    tick(offset, watts) {
      sys.unixtime = epoch + offset;
      if (watts !== undefined) source["em1:0"].act_power = watts;
      timer();
      timer(); // the clock has not advanced
    },
    by(kind) {return packets.filter(p => p.topic.endsWith("/" + kind)).map(p => p.data);}
  };
}

function signal(i) {
  return Math.round((i % 201 - 100) * 157) / 10;
}
const pair = device("both");
for (let i = 0; i <= 1800; ++i) pair.tick(i, signal(i));
const raw = pair.by("raw");
const batch = pair.by("batch");
assert.equal(raw.length, 1801);
assert.equal(batch.length, 3);
assert.equal(pair.by("health").length, 31);
assert.equal(pair.by("health")[1].mem_used, 1340);
for (const [k, b] of batch.entries()) {
  assert.equal(b.t0_s, epoch + 600 * k);
  assert.equal(b.mode, "batch");
  assert.equal(b.src, "em1:0.act_power");
  assert.equal(b.dt_s, 1);
  assert.equal(b.window_s, 600);
  assert.equal(b.p_w.length, 600);
  for (const [j, value] of b.p_w.entries()) {
    const r = raw[600 * k + j];
    assert.equal(r.t0_s, b.t0_s + j);
    assert.deepEqual(r.p_w, [value]);
    assert.equal(value, signal(j + 600 * k));
  }
}
for (const [status, channel, value] of [
  [{"em:0": {a_act_power: 41, total_act_power: 99}}, 0, 41],
  [{"em:0": {c_act_power: -35}}, 2, -35],
  [{"em:0": {a_act_power: 41, total_act_power: 99}}, -1, 99],
  [{"em1:1": {act_power: 104.39, aprt_power: 115}}, 1, 104.4],
  [{"switch:0": {apower: 15, aenergy: {total: 999}}}, 0, 15],
  [{"pm1:0": {apower: 1}}, 0, 1],
]) {
  const d = device("raw", status, channel);
  d.tick(0);
  assert.deepEqual(d.by("raw")[0].p_w, [value]);
  assert.equal(d.by("batch").length, 0);
}
assert.equal(device("raw", {"em1:0": {aprt_power: 10}}).timer, undefined);
assert.equal(device("raw", {"em1:0": {act_power: 50}}, -1).timer, undefined);
const part = device("batch");
part.tick(593, 2);
part.tick(593, 8);
part.tick(580, 7);
part.tick(595, null);
part.tick(596, 0);
part.tick(600, -11.12);
part.tick(1801, 123); // no packet invented for an entirely absent window
assert.equal(part.by("raw").length, 0);
assert.equal(part.by("batch").length, 2);
assert.deepEqual(part.by("batch")[0].p_w,
  Array(593).fill(null).concat([2, null, null, 0, null, null, null]));
assert.deepEqual(part.by("batch")[1].p_w, [-11.1].concat(Array(599).fill(null)));
const gap = device("raw");
gap.mqtt.online = false;
gap.tick(0, 77);
gap.mqtt.online = true;
gap.tick(60, Infinity);
assert.equal(gap.by("health")[0].unqueued, 2);
assert.equal(gap.by("health")[0].skipped, 59);
assert.deepEqual(gap.by("raw")[0].p_w, [null]);

if (process.argv.includes("--jsonl")) {
  for (const packet of pair.packets) console.log(JSON.stringify(packet));
} else {
  console.log("OK. Simulated raw samples:", raw.length, "batches:", batch.length,
    "batch sizes in bytes:", batch.map(b => Buffer.byteLength(JSON.stringify(b))));
}
