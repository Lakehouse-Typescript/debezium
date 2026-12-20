import { execFile } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const temporary = await mkdtemp(join(tmpdir(), 'debezium-package-'));
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
const environment = { ...process.env };
delete environment.NODE_PATH;
delete environment.NODE_OPTIONS;
const options = { env: environment, maxBuffer: 10 * 1024 * 1024, timeout: 180_000 };

try {
  const { stdout } = await run(npm, ['pack', '--ignore-scripts', '--json', '--pack-destination', temporary], { ...options, cwd: root });
  const [{ filename }] = JSON.parse(stdout);
  await writeFile(join(temporary, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  await run(npm, ['install', '--ignore-scripts', '--omit=optional', '--no-audit', '--no-fund', join(temporary, filename)],
    { ...options, cwd: temporary });
  await copyFile(join(root, 'scripts/fixtures/packed-install.mjs'), join(temporary, 'check.mjs'));
  await copyFile(join(root, 'scripts/fixtures/packed-types.ts'), join(temporary, 'check.ts'));
  const result = await run(process.execPath, ['check.mjs'], { ...options, cwd: temporary });
  process.stdout.write(result.stdout);
  await run(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '--noEmit', '--strict',
    '--target', 'ES2022', '--module', 'NodeNext', '--moduleResolution', 'NodeNext', '--skipLibCheck', 'false', 'check.ts'],
  { ...options, cwd: temporary });
  process.stdout.write('Strict TypeScript imports passed without optional clients.\n');
} finally {
  await rm(temporary, { recursive: true, force: true });
}
