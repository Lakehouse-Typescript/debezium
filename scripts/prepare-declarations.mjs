import { readdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const manifest = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
const optional = new Set(Object.entries(manifest.peerDependenciesMeta)
  .filter(([, metadata]) => metadata.optional)
  .map(([name]) => name));

function packageName(specifier) {
  const parts = specifier.split('/');
  return specifier.startsWith('@') ? parts.slice(0, 2).join('/') : parts[0];
}

async function prepare(directory) {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      await prepare(path);
    } else if (entry.name.endsWith('.d.ts')) {
      const source = await readFile(path, 'utf8');
      const prepared = source.replace(/^import type [^\n]* from ['"]([^'"]+)['"];?$/gmu, (line, specifier) =>
        optional.has(packageName(specifier)) ? '// @ts-ignore Optional peer dependency.\n' + line : line);
      if (prepared !== source) await writeFile(path, prepared);
    }
  }
}

await prepare(fileURLToPath(new URL('../dist/', import.meta.url)));
