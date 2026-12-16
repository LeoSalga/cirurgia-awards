/* Minimal MQTT 3.1.1 client over WebSocket, shared by the deck and the phone pages (no dependencies). */
(function () {
'use strict';
var BROKER = 'wss://broker.hivemq.com:8884/mqtt';
var enc = new TextEncoder(), dec = new TextDecoder();
function str(s) { var b = enc.encode(s); return [b.length >> 8, b.length & 255].concat(Array.from(b)); }
function packet(head, body) {
  var len = body.length, out = [head];
  do { var d = len % 128; len = (len - d) / 128; out.push(len ? d | 128 : d); } while (len);
  return new Uint8Array(out.concat(body));
}
// opts: { topics: [filters], onMessage(topic, data, retained), onStatus(online), onConnect(), onSubscribed() }
window.mqttConnect = function (opts) {
  var ws, buf = new Uint8Array(0), pid = 0, ping = null, ready = false, pending = {};
  var clientId = 'cia' + Math.random().toString(36).slice(2, 12);
  function nextId() { pid = pid % 65535 + 1; return pid; }
  function raw(p) { if (ws && ws.readyState === 1) ws.send(p); }
  function sendPublish(m) {
    var body = str(m.topic).concat([m.id >> 8, m.id & 255], Array.from(enc.encode(m.payload)));
    raw(packet(0x32 | (m.retain ? 1 : 0), body));
  }
  function handle(head, body) {
    var type = head >> 4;
    if (type === 2) { // CONNACK
      if (body[1] !== 0) return ws.close();
      ready = true; if (opts.onStatus) opts.onStatus(true);
      if (opts.onConnect) opts.onConnect();
      var id = nextId(), sub = [id >> 8, id & 255];
      (opts.topics || []).forEach(function (t) { sub = sub.concat(str(t), [0]); });
      if (sub.length > 2) raw(packet(0x82, sub));
      Object.keys(pending).forEach(function (k) { sendPublish(pending[k]); });
    } else if (type === 3) { // PUBLISH (subscriptions use QoS 0, so there is no packet id)
      var n = body[0] * 256 + body[1], topic = dec.decode(body.subarray(2, 2 + n));
      try { opts.onMessage(topic, JSON.parse(dec.decode(body.subarray(2 + n))), !!(head & 1)); } catch (e) {}
    } else if (type === 4) { // PUBACK
      var k = body[0] * 256 + body[1], m = pending[k];
      if (m) { delete pending[k]; if (m.done) m.done(); }
    } else if (type === 9) { if (opts.onSubscribed) opts.onSubscribed(); }
  }
  function feed(chunk) {
    var joined = new Uint8Array(buf.length + chunk.length); joined.set(buf); joined.set(chunk, buf.length); buf = joined;
    for (;;) {
      var len = 0, mul = 1, i = 1, d;
      do { if (i >= buf.length) return; d = buf[i++]; len += (d & 127) * mul; mul *= 128; } while (d & 128);
      if (buf.length < i + len) return;
      var head = buf[0], body = buf.slice(i, i + len); buf = buf.slice(i + len);
      handle(head, body);
    }
  }
  function open() {
    buf = new Uint8Array(0);
    ws = new WebSocket(BROKER, 'mqtt'); ws.binaryType = 'arraybuffer';
    ws.onopen = function () {
      raw(packet(0x10, str('MQTT').concat([4, 2, 0, 30], str(clientId))));
      clearInterval(ping); ping = setInterval(function () { raw(new Uint8Array([0xC0, 0])); }, 20000);
    };
    ws.onmessage = function (e) { feed(new Uint8Array(e.data)); };
    ws.onclose = function () { ready = false; clearInterval(ping); if (opts.onStatus) opts.onStatus(false); setTimeout(open, 1500); };
  }
  open();
  return {
    // done() runs only after the broker acknowledges; unacknowledged messages are resent on reconnect
    publish: function (topic, obj, retain, done) {
      var m = { id: nextId(), topic: topic, payload: JSON.stringify(obj), retain: retain, done: done };
      pending[m.id] = m; if (ready) sendPublish(m);
      return function () { delete pending[m.id]; }; // cancel
    }
  };
};
})();
