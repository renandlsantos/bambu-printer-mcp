import assert from 'node:assert/strict';
import { test } from 'node:test';
import net from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { Duplex } from 'node:stream';
import { MqttClient } from 'mqtt';
import { BambuClient } from 'bambu-node';
import { BambuImplementation } from '../dist/printers/bambu.js';

const host = '127.0.0.1';
const serial = '039TEST';
const token = 'DUMMY';
const key = `${host}-${serial}-${token}`;
const reconnectPeriod = 50;

function captureClients(t, prepare) {
  const clients = [];
  const on = BambuClient.prototype.on;
  t.mock.method(BambuClient.prototype, 'on', function (event, listener) {
    if (!clients.includes(this)) {
      clients.push(this);
      prepare(this);
    }
    return on.call(this, event, listener);
  });
  return clients;
}

for (const attempts of [1, 3]) {
  test(`${attempts} failed connections leave no sockets or reconnect timers`, { timeout: 10000 }, async t => {
    const sockets = new Set();
    let connections = 0;
    const broker = net.createServer(socket => {
      connections++;
      sockets.add(socket);
      socket.on('error', () => {});
      socket.on('close', () => sockets.delete(socket));
      socket.resume();
      // No TLS handshake or CONNACK: the real MQTT client must time out.
    });
    const clients = captureClients(t, client => {
      client.config.port = broker.address().port;
      Object.assign(client.clientOptions, { connectTimeout: 80, reconnectInterval: reconnectPeriod });
    });
    t.after(async () => {
      await Promise.all(clients.map(client => client.disconnect(true)));
      for (const socket of sockets) socket.destroy();
      if (broker.listening) await new Promise(resolve => broker.close(resolve));
    });
    await new Promise((resolve, reject) => {
      broker.once('error', reject);
      broker.listen(0, host, resolve);
    });
    const store = new BambuImplementation().printerStore;
    for (let attempt = 0; attempt < attempts; attempt++) {
      await assert.rejects(store.getPrinter(host, serial, token), /timeout/i);
    }
    const afterRejection = connections;
    await delay(4 * reconnectPeriod);
    assert.equal(afterRejection, attempts);
    assert.equal(connections, afterRejection, 'discarded clients must not reconnect');
    assert.equal(sockets.size, 0, 'all broker sockets close');
    for (const client of clients) {
      assert.ok(client.mqttClient.reconnectTimer == null);
      assert.equal(client.mqttClient.disconnecting || client.mqttClient.disconnected, true);
    }
  });
}

function simulatedClients(t, { rejectClose = false, connect } = {}) {
  const closes = new Map();
  const clients = captureClients(t, client => {
    client.connect = connect ? () => connect(client) : async () => { client.emit('client:connect'); };
    client.disconnect = async force => {
      closes.set(client, [...(closes.get(client) ?? []), force]);
      client.emit('client:disconnect');
      if (rejectClose) throw new Error('synthetic close failure');
    };
  });
  return { clients, closes };
}

for (const event of ['client:error', 'client:disconnect']) {
  test(`${event} closes the client and late events preserve its replacement`, async t => {
    const { closes } = simulatedClients(t);
    const store = new BambuImplementation().printerStore;
    const old = await store.getPrinter(host, serial, token);
    old.emit(event, new Error('synthetic transport failure'));
    assert.equal(store.printers.has(key), false);
    await Promise.resolve();
    assert.deepEqual(closes.get(old), [true]);
    const replacement = await store.getPrinter(host, serial, token);
    assert.notEqual(replacement, old);
    store.updateReportSnapshot(key, { gcode_state: 'IDLE' });
    store.claimRefresh(host, serial, token, 1000);
    old.emit('client:connect');
    assert.equal(store.printers.get(key), replacement, 'late reconnect cannot reenter cache');
    old.emit(event, new Error('late transport failure'));
    old.emit('rawMessage', 'device/039TEST/report', Buffer.from(JSON.stringify({ print: { gcode_state: 'FAILED' } })));
    old.emit('printer:dataUpdate', {}, { gcode_state: 'RUNNING' });
    assert.equal(await store.getPrinter(host, serial, token), replacement);
    assert.equal(store.getCachedReport(host, serial, token).gcode_state, 'IDLE');
    assert.equal(store.claimRefresh(host, serial, token, 1000), false);
    assert.deepEqual(closes.get(old), [true], 'discard is idempotent');
  });
}

test('forgetPrinter force-closes once and contains close failures', async t => {
  const { closes } = simulatedClients(t, { rejectClose: true });
  const store = new BambuImplementation().printerStore;
  const client = await store.getPrinter(host, serial, token);
  store.forgetPrinter(client);
  store.forgetPrinter(client);
  await delay(0);
  assert.equal(store.printers.has(key), false);
  assert.deepEqual(closes.get(client), [true]);
  client.emit('client:connect');
  assert.equal(store.printers.has(key), false);
});

test('a rejected initial connection closes even without an error event', async t => {
  const { clients, closes } = simulatedClients(t, {
    connect: async () => { throw new Error('synthetic connect failure'); },
  });
  const store = new BambuImplementation().printerStore;
  await assert.rejects(store.getPrinter(host, serial, token), /synthetic connect failure/);
  assert.deepEqual(closes.get(clients[0]), [true]);
  assert.equal(store.initialConnectionPromises.size, 0);
});

test('an old pending rejection does not remove the replacement connection', async t => {
  let rejectOld;
  const { clients } = simulatedClients(t, {
    connect: client => clients.indexOf(client) === 0
      ? new Promise((_resolve, reject) => { rejectOld = reject; })
      : Promise.resolve(client.emit('client:connect')),
  });
  const store = new BambuImplementation().printerStore;
  const pending = store.getPrinter(host, serial, token);
  // The old caller may see the disconnect or its own late connect error; the replacement must survive either way.
  const rejected = assert.rejects(pending, /disconnected before initial connection|synthetic old failure/);
  clients[0].emit('client:disconnect');
  const replacement = await store.getPrinter(host, serial, token);
  rejectOld(new Error('synthetic old failure'));
  await rejected;
  assert.equal(store.printers.get(key), replacement);
});

test('successful connections remain cached and share initial connection work', async t => {
  let resolveConnect;
  const { clients, closes } = simulatedClients(t, {
    connect: client => new Promise(resolve => {
      resolveConnect = () => { client.emit('client:connect'); resolve(); };
    }),
  });
  const store = new BambuImplementation().printerStore;
  const first = store.getPrinter(host, serial, token);
  const second = store.getPrinter(host, serial, token);
  resolveConnect();
  assert.equal(await first, await second);
  assert.equal(await store.getPrinter(host, serial, token), clients[0]);
  assert.equal(clients.length, 1);
  assert.equal(closes.size, 0);
});

test('disconnect before connecting rejects all waiting callers and clears state', async t => {
  const { clients, closes } = simulatedClients(t, { connect: () => new Promise(() => {}) });
  const store = new BambuImplementation().printerStore;
  const first = store.getPrinter(host, serial, token);
  const second = store.getPrinter(host, serial, token);
  store.updateReportSnapshot(key, { gcode_state: 'IDLE' });
  store.claimRefresh(host, serial, token, 1000);
  const rejected = Promise.all([first, second].map(async pending => {
    const result = await Promise.race([
      pending.then(() => 'resolved', error => error),
      delay(100).then(() => 'still pending'),
    ]);
    assert.ok(result instanceof Error, `expected rejection, got ${result}`);
    assert.match(result.message, /disconnected before initial connection/i);
  }));
  clients[0].emit('client:disconnect');
  await rejected;
  assert.deepEqual(closes.get(clients[0]), [true]);
  for (const field of ['printers', 'connectingPrinters', 'initialConnectionPromises', 'reportSnapshots',
    'reportTimes', 'refreshTimes', 'initialReportPromises', 'initialReportResolvers']) {
    assert.equal(store[field].has(key), false, `${field} is cleared`);
  }
});

test('discard clears the MQTT reconnect timer armed after offline is emitted', async t => {
  const stream = new Duplex({ read() {}, write(_bytes, _encoding, callback) { callback(); } });
  const mqtt = new MqttClient(() => stream, { manualConnect: true, reconnectPeriod, connectTimeout: 1000 });
  mqtt.on('error', () => {});
  mqtt.connect();
  t.after(() => mqtt.end(true));
  const clients = captureClients(t, client => {
    client.mqttClient = mqtt;
    client.connect = async () => { client.emit('client:connect'); };
    mqtt.on('offline', () => client.emit('client:disconnect'));
  });
  const store = new BambuImplementation().printerStore;
  await store.getPrinter(host, serial, token);
  let reconnects = 0;
  mqtt.on('reconnect', () => reconnects++);
  stream.destroy();
  await delay(4 * reconnectPeriod);
  assert.equal(reconnects, 0);
  assert.ok(mqtt.reconnectTimer == null, 'no reconnect timer survives discard');
  assert.equal(mqtt.disconnecting || mqtt.disconnected, true);
  assert.equal(store.printers.has(key), false);
  clients[0].emit('client:connect');
  assert.equal(store.printers.has(key), false);
});

test('disconnectAll discards pending connections and ignores their late connect events', async t => {
  const { clients, closes } = simulatedClients(t, { connect: () => new Promise(() => {}) });
  const store = new BambuImplementation().printerStore;
  const pending = store.getPrinter(host, serial, token);
  const rejected = assert.rejects(Promise.race([
    pending,
    delay(100).then(() => { throw new Error('connection is still pending'); }),
  ]), /disconnected before initial connection/);
  await store.disconnectAll();
  await rejected;
  assert.deepEqual(closes.get(clients[0]), [true]);
  assert.equal(store.connectingPrinters.size, 0);
  assert.equal(store.initialConnectionPromises.size, 0);
  clients[0].emit('client:connect');
  assert.equal(store.printers.size, 0);
});
