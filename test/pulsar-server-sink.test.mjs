import assert from 'node:assert/strict';
import test from 'node:test';
import { PulsarServerSink } from '../dist/server/pulsar-sink.js';

let pulsarClientInstalled = true;
try {
  import.meta.resolve('pulsar-client');
} catch {
  pulsarClientInstalled = false;
}

test('Pulsar sink explains how to install its optional native client', { skip: pulsarClientInstalled }, () => {
  assert.throws(
    () => new PulsarServerSink({ clientConfig: { serviceUrl: 'pulsar://localhost:6650' } }),
    {
      name: 'ConnectDataError',
      message: /npm install pulsar-client/,
    },
  );
});
