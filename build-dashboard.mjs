import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';

// Resolve trusted build inputs through Node so the bundler does not enumerate
// inaccessible workstation profile ancestors.
const entry = fileURLToPath(new URL('./dashboard.js', import.meta.url));
const result = await build({
  stdin: { contents: await readFile(entry, 'utf8'), sourcefile: 'dashboard.js' },
  bundle: true,
  format: 'esm',
  minify: true,
  legalComments: 'inline',
  write: false,
  plugins: [{
    name: 'node-package-resolution',
    setup(builder) {
      builder.onResolve({ filter: /.*/ }, args => ({
        path: createRequire(args.namespace === 'package-source' ? args.importer : entry).resolve(args.path),
        namespace: 'package-source',
      }));
      builder.onLoad({ filter: /.*/, namespace: 'package-source' }, async args => ({
        contents: await readFile(args.path, 'utf8'),
        loader: 'js',
      }));
    },
  }],
});
const dist = new URL('./dist/', import.meta.url);
await mkdir(dist, { recursive: true });
await writeFile(new URL('dashboard.js', dist), result.outputFiles[0].contents);
