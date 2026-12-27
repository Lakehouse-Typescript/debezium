import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  DebeziumError, isDebeziumError,
} from 'debezium/errors';
import { isDebeziumError as fromRoot } from 'debezium';

test('isDebeziumError matches the public class', () => {
  assert.equal(fromRoot, isDebeziumError);
  const error = new DebeziumError('Connector stopped');
  assert.ok(isDebeziumError(error));
  assert.equal(isDebeziumError(new Error(error.message)), false);
  assert.equal(isDebeziumError(null), false);
});
