import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import {
  ConfigDefinition, ConnectorRegistry, ConnectRestApi, ConnectWorker, MemorySourceOffsetStore,
} from '../dist/index.js';

// Expected statuses and payloads were recorded from a Kafka Connect 4.1.1 standalone worker.
async function startConnect(t) {
  const state = { failing: false, starts: 0 };
  const registry = new ConnectorRegistry([{
    name: 'test', kind: 'source',
    create: () => ({
      version: () => '1', start() {}, stop() {},
      configDefinition: () => new ConfigDefinition([
        { name: 'topic', type: 'string', required: true, importance: 'high', documentation: 'Target topic' },
        { name: 'batch.size', type: 'int', defaultValue: 10, importance: 'low', group: 'Tuning' },
      ]),
      taskConfigs: () => [{}],
      taskFactory: () => ({ create: () => ({
        start() { state.starts += 1; }, stop() {},
        async poll() { if (state.failing) throw new Error('database is gone'); return null; },
      }) }),
    }),
  }]);
  const worker = new ConnectWorker({
    registry, workerId: 'w1', idlePollIntervalMs: 1,
    createSourceRecordWriter: () => ({ async writeBatch() {} }), createSourceOffsetStore: () => new MemorySourceOffsetStore(),
  });
  const api = new ConnectRestApi(worker, { port: 0 });
  const { port } = await api.listen();
  t.after(async () => { await api.close(); await worker.close(); });
  const call = async (method, path, body) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method, headers: { connection: 'close' }, ...(body === undefined ? {} : { body: typeof body === 'string' ? body : JSON.stringify(body) }),
    });
    const text = await response.text();
    return { status: response.status, text, body: text.length === 0 ? undefined : JSON.parse(text), location: response.headers.get('location') };
  };
  const until = async (expected) => {
    while ((await call('GET', '/connectors/a/status')).body.connector.state !== expected) await delay(2);
  };
  return { call, state, until, worker };
}

const config = { 'connector.class': 'test', topic: 't' };
const info = (extra = {}) => ({ name: 'a', config: { ...config, name: 'a', ...extra }, tasks: [{ connector: 'a', task: 0 }], type: 'source' });

test('PUT config creates a missing connector and updates an existing one', async (t) => {
  const { call, until } = await startConnect(t);
  const created = await call('PUT', '/connectors/a/config', config);
  assert.equal(created.status, 201);
  assert.match(created.location, /\/connectors\/a$/);
  assert.deepEqual([created.body.name, created.body.type, created.body.config], ['a', 'source', { ...config, name: 'a' }]);
  await until('RUNNING');
  const updated = await call('PUT', '/connectors/a/config', { ...config, 'batch.size': 5, flag: true, unset: null });
  assert.deepEqual([updated.status, updated.body.name, updated.body.config], [200, 'a', { ...config, name: 'a', 'batch.size': '5', flag: 'true' }]);
  await until('RUNNING');
  const patched = await call('PATCH', '/connectors/a/config', { 'batch.size': null, flag: null });
  assert.deepEqual([patched.status, patched.body.name, patched.body.config], [200, 'a', { ...config, name: 'a' }]);
  assert.equal((await call('PATCH', '/connectors/missing/config', {})).status, 404);
});

test('creating a connector returns its full description and checks its name', async (t) => {
  const { call } = await startConnect(t);
  const created = await call('POST', '/connectors', { name: 'a', config, initial_state: 'stopped' });
  assert.equal(created.status, 201);
  assert.match(created.location, /\/connectors\/a$/);
  assert.deepEqual(created.body, { ...info(), tasks: [] });
  assert.equal((await call('POST', '/connectors', { name: 'a', config })).status, 409);
  for (const response of [
    await call('POST', '/connectors', { name: 'b', config: { ...config, name: 'other' } }),
    await call('PUT', '/connectors/a/config', { ...config, name: 'other' }),
  ]) {
    assert.equal(response.status, 400);
    assert.match(response.body.message, /^Connector name configuration \(other\) doesn't match connector name in the URL/);
  }
  assert.deepEqual((await call('GET', '/connectors')).body, ['a']);
});

test('connectors can be listed with their status and info', async (t) => {
  const { call, until } = await startConnect(t);
  await call('POST', '/connectors', { name: 'a', config });
  await until('RUNNING');
  const { body } = await call('GET', '/connectors?expand=status&expand=info');
  assert.deepEqual(body.a.info, info());
  assert.deepEqual(body.a.status, {
    name: 'a', connector: { state: 'RUNNING', worker_id: 'w1' }, tasks: [{ id: 0, state: 'RUNNING', worker_id: 'w1' }], type: 'source',
  });
  assert.deepEqual(Object.keys((await call('GET', '/connectors?expand=info')).body.a), ['info']);
  assert.equal((await call('GET', '/health')).body.status, 'healthy');
});

test('a failed connector can be restarted through the connector or its task', async (t) => {
  const { call, state, until } = await startConnect(t);
  await call('POST', '/connectors', { name: 'a', config });
  for (const path of ['restart', 'tasks/0/restart']) {
    state.failing = true;
    await until('FAILED');
    state.failing = false;
    assert.equal((await call('POST', `/connectors/a/${path}`)).status, 204);
    await until('RUNNING');
    assert.equal((await call('GET', '/connectors/a/tasks/0/status')).body.state, 'RUNNING');
  }
  assert.equal((await call('POST', '/connectors/a/tasks/7/restart')).status, 404);
  assert.equal((await call('POST', '/connectors/missing/tasks/0/restart')).status, 404);
  const restarted = await call('POST', '/connectors/a/restart?includeTasks=true');
  assert.deepEqual([restarted.status, restarted.body.name, restarted.body.tasks.length], [202, 'a', 1]);
});

test('restarting keeps a paused connector paused and does not start a stopped one', async (t) => {
  const { call, state, until } = await startConnect(t);
  await call('POST', '/connectors', { name: 'a', config });
  await until('RUNNING');
  assert.equal((await call('PUT', '/connectors/a/pause')).status, 202);
  await call('POST', '/connectors/a/restart?includeTasks=true');
  await delay(20);
  await until('PAUSED');
  assert.equal(state.starts, 2);
  assert.equal((await call('PUT', '/connectors/a/stop')).status, 204);
  await call('POST', '/connectors/a/restart?includeTasks=true');
  await delay(20);
  await until('STOPPED');
  assert.equal(state.starts, 2);
});

test('offsets keep 64-bit values and can be removed for one partition', async (t) => {
  const { call } = await startConnect(t);
  await call('POST', '/connectors', { name: 'a', config });
  const entry = (server, lsn) => `{"partition":{"server":"${server}"},"offset":{"lsn":${lsn}}}`;
  const running = await call('PATCH', '/connectors/a/offsets', `{"offsets":[${entry('x', 1)}]}`);
  assert.equal(running.status, 400);
  await call('PUT', '/connectors/a/stop');
  const altered = await call('PATCH', '/connectors/a/offsets', `{"offsets":[${entry('x', '9007199254740993')},${entry('y', 2)}]}`);
  assert.deepEqual([altered.status, altered.body], [200, { message: 'The offsets for this connector have been altered successfully' }]);
  assert.equal((await call('GET', '/connectors/a/offsets')).text, `{"offsets":[${entry('x', '9007199254740993')},${entry('y', 2)}]}`);
  await call('PATCH', '/connectors/a/offsets', { offsets: [{ partition: { server: 'x' }, offset: null }] });
  assert.equal((await call('GET', '/connectors/a/offsets')).text, `{"offsets":[${entry('y', 2)}]}`);
  assert.equal((await call('PATCH', '/connectors/a/offsets', { offsets: [] })).status, 400);
  assert.deepEqual((await call('DELETE', '/connectors/a/offsets')).body, { message: 'The offsets for this connector have been reset successfully' });
  assert.equal((await call('GET', '/connectors/a/offsets')).text, '{"offsets":[]}');
});

test('config definitions carry every field that Connect clients expect', async (t) => {
  const { call } = await startConnect(t);
  const { body } = await call('PUT', '/connector-plugins/test/config/validate', config);
  assert.deepEqual(body.configs, [{
    definition: {
      name: 'topic', type: 'STRING', required: true, default_value: null, importance: 'HIGH', documentation: 'Target topic',
      group: null, width: 'NONE', display_name: 'topic', dependents: [], order: -1,
    },
    value: { name: 'topic', value: 't', recommended_values: [], errors: [], visible: true },
  }, {
    definition: {
      name: 'batch.size', type: 'INT', required: false, default_value: '10', importance: 'LOW', documentation: '',
      group: 'Tuning', width: 'NONE', display_name: 'batch.size', dependents: [], order: 1,
    },
    value: { name: 'batch.size', value: '10', recommended_values: [], errors: [], visible: true },
  }]);
});
