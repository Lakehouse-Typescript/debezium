import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import test from 'node:test';
import { DEBEZIUM_VERSION } from '../dist/core/version.js';
import { createBuiltInConnectorRegistry } from '../dist/index.js';

test('every connector reports the version of the package', async () => {
  const { version } = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
  assert.equal(DEBEZIUM_VERSION, version);
  const plugins = createBuiltInConnectorRegistry().list();
  assert.ok(plugins.length >= 11);
  for (const plugin of plugins) assert.equal(plugin.version, version, plugin.name);
});

test('no source file repeats the version', async () => {
  const source = new URL('../src/', import.meta.url);
  const files = (await readdir(source, { recursive: true })).filter((file) => file.endsWith('.ts') && !file.endsWith('core/version.ts'));
  for (const file of files) assert.doesNotMatch(await readFile(new URL(file, source), 'utf8'), /version\D{0,20}'0\.\d+\.\d+'/i, file);
});
