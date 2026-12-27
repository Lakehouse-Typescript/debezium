import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ConnectWorker,
  DebeziumEngine,
  DebeziumServer,
  ConnectRestApi,
  DebeziumServerApi,
} from 'debezium';

for (const Resource of [ConnectWorker, ConnectRestApi, DebeziumServerApi]) {
  test(`${Resource.name} forwards close failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.close = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}

for (const Resource of [DebeziumEngine, DebeziumServer]) {
  test(`${Resource.name} forwards stop failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.stop = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}
