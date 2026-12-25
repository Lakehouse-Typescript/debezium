import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import kafkajs from 'kafkajs';
import {
  ConfigDefinition,
  ConfigProviderClassName,
  ConnectorRegistry,
  ConnectWorker,
  KafkaJsConnectConfigBackingStore,
  KafkaJsConnectStatusBackingStore,
  KafkaJsConnectWorkerGroup,
  MemorySourceOffsetStore,
} from '../dist/index.js';

const options = { timeout: 15_000 };
const kafka = { brokers: ['127.0.0.1:1'] };
const createTopic = { replicationFactor: 1 };

/** Replaces the KafkaJS clients with an in-memory log and consumer groups. */
function fakeKafka(t, { settled = true } = {}) {
  const topics = new Map();
  const groups = new Map();
  const events = { CRASH: 'crash', GROUP_JOIN: 'join', HEARTBEAT: 'heartbeat', REBALANCING: 'rebalancing' };
  const leaderless = new Set();

  function rebalance(groupId) {
    const members = groups.get(groupId) ?? [];
    for (const member of members) member.emit(events.REBALANCING, { payload: { groupId } });
    for (const [index, member] of members.entries()) {
      const partitions = topics.get(member.topic).map((_, partition) => partition).filter((partition) => partition % members.length === index);
      member.emit(events.GROUP_JOIN, { payload: {
        groupId, memberId: member.id, leaderId: members[0].id, isLeader: index === 0, memberAssignment: { [member.topic]: partitions },
      } });
    }
  }

  let ids = 0;
  class Consumer extends EventEmitter {
    events = events;
    id = `member-${ids++}`;
    positions = new Map();
    constructor({ groupId }) { super(); this.groupId = groupId; }
    on(name, listener) { super.on(name, listener); return () => this.off(name, listener); }
    async connect() {}
    async disconnect() {}
    async subscribe({ topic }) { this.topic = topic; }
    async run({ eachMessage }) {
      this.running = true;
      const members = groups.get(this.groupId) ?? [];
      groups.set(this.groupId, [...members, this]);
      rebalance(this.groupId);
      this.loop = (async () => {
        while (this.running) {
          await nextTurn();
          for (const [partition, log] of topics.get(this.topic).entries()) {
            const position = this.positions.get(partition) ?? 0;
            if (position >= log.length) continue;
            this.positions.set(partition, position + 1);
            await eachMessage({ topic: this.topic, partition, message: log[position] });
          }
        }
      })();
    }
    async stop() {
      if (!this.running) return;
      this.running = false;
      await this.loop;
      groups.set(this.groupId, groups.get(this.groupId).filter((member) => member !== this));
      rebalance(this.groupId);
    }
  }

  const buffer = (value) => (value === null ? null : Buffer.from(value));
  t.mock.method(kafkajs.Kafka.prototype, 'consumer', (config) => new Consumer(config));
  t.mock.method(kafkajs.Kafka.prototype, 'producer', (options = {}) => ({
    route: options.createPartitioner?.(),
    async connect() {}, async disconnect() {},
    async send({ topic, messages }) {
      await nextTurn();
      const receipts = new Map();
      for (const message of messages) {
        const { key, value } = message;
        const partitionMetadata = topics.get(topic).map((_, partitionId) => ({ partitionId, leader: 1 }));
        const partition = this.route?.({ topic, partitionMetadata, message }) ?? message.partition ?? 0;
        const log = topics.get(topic)[partition];
        log.push({ key: buffer(key), value: buffer(value), offset: String(log.length) });
        if (!receipts.has(partition)) {
          receipts.set(partition, { topicName: topic, partition, errorCode: 0, baseOffset: String(log.length - 1) });
        }
      }
      return [...receipts.values()];
    },
  }));
  t.mock.method(kafkajs.Kafka.prototype, 'admin', () => ({
    async connect() {}, async disconnect() {},
    async listTopics() { return [...topics.keys()]; },
    async createTopics({ topics: created }) {
      for (const { topic, numPartitions } of created) {
        topics.set(topic, Array.from({ length: numPartitions }, () => []));
        if (!settled) leaderless.add(topic);
      }
    },
    async fetchTopicOffsets(topic) {
      if (leaderless.delete(topic)) {
        throw new kafkajs.KafkaJSProtocolError({ type: 'NOT_LEADER_FOR_PARTITION', code: 6, retriable: true, message: 'not the leader' });
      }
      const partitions = topics.get(topic)
        .map((log, partition) => ({ partition, low: '0', high: String(log.length), offset: String(log.length) }));
      return settled ? partitions : partitions.reverse();
    },
  }));
  return topics;
}

function testConnector(running, worker = 'w') {
  return {
    name: 'test', kind: 'source',
    create: () => ({
      version: () => '1', start(config) { this.config = config; }, stop() {},
      configDefinition: () => new ConfigDefinition([{ name: 'credential', type: 'password' }]),
      taskConfigs(maxTasks) { return Array.from({ length: maxTasks }, (_, id) => ({ ...this.config, id: String(id) })); },
      taskFactory: () => ({ create: () => ({
        start({ id, fail, credential }) {
          if (fail !== undefined) throw new Error(`Login with ${credential} failed`);
          this.key = `${worker}:${id}`;
          running.push(this.key);
        },
        async poll() { return null; },
        stop() { if (this.key !== undefined) running.splice(running.indexOf(this.key), 1); },
      }) }),
    }),
  };
}

function workerOptions(connector) {
  return {
    registry: new ConnectorRegistry([connector]), idlePollIntervalMs: 1,
    createSourceRecordWriter: () => ({ async writeBatch() {} }),
    createSourceOffsetStore: () => new MemorySourceOffsetStore(),
  };
}

async function until(condition) {
  while (!condition()) await delay(1);
}

const config = (extra = {}) => ({ 'connector.class': 'test', 'tasks.max': '1', ...extra });

test('task configs and statuses written by one worker can be read by the others', options, async (t) => {
  fakeKafka(t);
  const stores = [];
  t.after(() => Promise.all(stores.map((store) => store.close())));
  const [writer, reader] = [
    await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic }),
    await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs' }),
  ];
  const [statusWriter, statusReader] = [
    await KafkaJsConnectStatusBackingStore.open({ kafka, topic: 'status', createTopic }),
    await KafkaJsConnectStatusBackingStore.open({ kafka, topic: 'status' }),
  ];
  stores.push(writer, reader, statusWriter, statusReader);
  await writer.putConnectorConfig('orders', config());
  await writer.putTaskConfigs('orders', [{ id: '0' }, { id: '1' }]);
  await statusWriter.putTaskStatus({ connector: 'orders', taskId: 1, state: 'RUNNING', workerId: 'w1', generation: 3 });
  await statusWriter.putTopicStatus({ topic: 'orders.items', connector: 'orders', task: 1, discoverTimestamp: 1766000000000 });
  await delay(20);
  assert.deepEqual(reader.getConnector('orders').taskConfigs, [{ id: '0' }, { id: '1' }]);
  assert.equal(statusReader.getTaskStatus('orders', 1)?.generation, 3);
  assert.deepEqual(statusReader.getConnectorTopics('orders'), ['orders.items']);
});

test('the config store reports each change once and in log order', options, async (t) => {
  fakeKafka(t);
  const store = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  t.after(() => store.close());
  const changes = [];
  store.subscribe((change) => changes.push(change.connector?.config.v ?? change.taskConfigs?.map(({ v }) => v).join() ?? change.type));
  for (const v of ['1', '2']) {
    await store.putConnectorConfig('orders', config({ v }));
    await store.putTaskConfigs('orders', [{ v }]);
    assert.deepEqual(store.getConnector('orders').taskConfigs, [{ v }]);
  }
  await store.removeConnectorConfig('orders');
  await delay(20);
  assert.deepEqual(changes, ['1', '1', '2', '2', 'connector-deleted']);
});

test('a record that cannot be parsed does not block the config topic', options, async (t) => {
  const topics = fakeKafka(t);
  const writer = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  await writer.putConnectorConfig('orders', config());
  await writer.close();
  for (const [key, value] of [['connector-orders', 'not json'], ['connector-other', '{"properties":5}'], ['target-state-orders', '{}']]) {
    const [log] = topics.get('configs');
    log.push({ key: Buffer.from(key), value: Buffer.from(value), offset: String(log.length) });
  }
  const store = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', snapshotTimeoutMs: 2_000 });
  t.after(() => store.close());
  assert.deepEqual(store.listConnectors(), ['orders']);
  assert.deepEqual(store.getConnector('orders').config, config());
});

test('a worker can start on topics it has just created', options, async (t) => {
  fakeKafka(t, { settled: false });
  const store = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  await store.close();
  // Brokers may also list the partitions in any order.
  const group = await KafkaJsConnectWorkerGroup.open({ kafka, groupId: 'workers', createTopic });
  assert.equal(group.currentAssignment.partitions.length, 256);
  await group.close();
});

test('workers share the tasks of a connector and follow its state', options, async (t) => {
  fakeKafka(t);
  const running = [];
  const opened = [];
  t.after(async () => { for (const resource of opened.reverse()) await resource.close(); });
  const open = async (workerId) => {
    const configBackingStore = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
    const statusBackingStore = await KafkaJsConnectStatusBackingStore.open({ kafka, topic: 'status', createTopic });
    const workerGroup = await KafkaJsConnectWorkerGroup.open({ kafka, groupId: 'workers', createTopic: { ...createTopic, partitions: 16 } });
    const worker = await ConnectWorker.open({
      ...workerOptions(testConnector(running, workerId)), configBackingStore, statusBackingStore, workerGroup, workerId,
    });
    opened.push(configBackingStore, statusBackingStore, workerGroup, worker);
    return { worker, workerGroup };
  };
  const tasks = () => running.map((key) => key.split(':')[1]).sort().join('');
  const workers = () => new Set(running.map((key) => key.split(':')[0])).size;

  const first = await open('a');
  await first.worker.addConnector({ name: 'orders', config: config({ 'tasks.max': '4' }) });
  await until(() => tasks() === '0123');
  const second = await open('b');
  await until(() => tasks() === '0123' && workers() === 2);
  await until(() => second.worker.getConnector('orders').tasks.map(({ state }) => state).join() === 'RUNNING,RUNNING,RUNNING,RUNNING');

  await second.worker.stopConnector('orders');
  await until(() => running.length === 0);
  await first.worker.resumeConnector('orders');
  await until(() => tasks() === '0123');
  await first.worker.updateConnectorConfig('orders', config({ 'tasks.max': '2' }));
  await until(() => tasks() === '01');

  await first.worker.close();
  await first.workerGroup.close();
  await until(() => tasks() === '01' && running.every((key) => key.startsWith('b:')));
  await second.worker.deleteConnector('orders');
  await until(() => running.length === 0);
});

test('a stored connector that cannot be loaded fails alone', options, async (t) => {
  fakeKafka(t);
  const running = [];
  const configBackingStore = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  t.after(() => configBackingStore.close());
  await configBackingStore.putConnectorConfig('broken', { 'connector.class': 'removed.Plugin' });
  await configBackingStore.putConnectorConfig('orders', config());
  const worker = await ConnectWorker.open({ ...workerOptions(testConnector(running)), configBackingStore });
  await until(() => running.length === 1);
  assert.equal(worker.getConnector('broken').state, 'FAILED');
  assert.match(worker.getConnector('broken').error, /removed\.Plugin/);
  await worker.deleteConnector('broken');
  assert.deepEqual(worker.listConnectors(), ['orders']);
  await worker.close();
  assert.deepEqual(running, []);
});

test('a stored connector can be stopped, resumed, and updated without extra restarts', options, async (t) => {
  fakeKafka(t);
  const running = [];
  let starts = 0;
  const connector = testConnector(running);
  const create = connector.create;
  connector.create = () => {
    const instance = create();
    const start = instance.start;
    instance.start = function (value) { starts += 1; return start.call(this, value); };
    return instance;
  };
  const configBackingStore = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  t.after(() => configBackingStore.close());
  const worker = await ConnectWorker.open({ ...workerOptions(connector), configBackingStore });
  await worker.addConnector({ name: 'orders', config: config() });
  await until(() => running.length === 1);
  await worker.stopConnector('orders');
  await delay(20);
  assert.deepEqual([worker.getConnector('orders').state, running.length], ['STOPPED', 0]);
  await worker.resumeConnector('orders');
  await until(() => running.length === 1);
  starts = 0;
  await worker.updateConnectorConfig('orders', config({ topic: 'changed' }));
  await delay(50);
  assert.equal(starts, 1);
  await worker.close();
});

test('resolved secrets are neither stored in task configs nor shown in errors', options, async (t) => {
  fakeKafka(t);
  const directory = await mkdtemp(join(tmpdir(), 'connect-secrets-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(join(directory, 'db.properties'), 'password=hunter2\n');
  const configBackingStore = await KafkaJsConnectConfigBackingStore.open({ kafka, topic: 'configs', createTopic });
  t.after(() => configBackingStore.close());
  const running = [];
  const worker = await ConnectWorker.open({
    ...workerOptions(testConnector(running)), configBackingStore,
    workerConfig: { 'config.providers': 'file', 'config.providers.file.class': ConfigProviderClassName.file },
  });
  const credential = `\${file:${join(directory, 'db.properties')}:password}`;
  await worker.addConnector({ name: 'orders', config: config({ credential, url: `db://${credential}` }) });
  await until(() => running.length === 1);
  await until(() => configBackingStore.getConnector('orders').taskConfigs.length === 1);
  assert.deepEqual(configBackingStore.getConnector('orders').taskConfigs, [
    { ...config({ credential, url: `db://${credential}` }), id: '0' },
  ]);
  assert.equal(worker.getTaskConfig('orders', 0).url, `db://${credential}`);
  await worker.patchConnectorConfig('orders', { fail: 'yes' });
  await until(() => worker.getConnector('orders').state === 'FAILED');
  assert.equal(worker.getConnector('orders').error, 'Login with [hidden] failed');
  await worker.close();
});
