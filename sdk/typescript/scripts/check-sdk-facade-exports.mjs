import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const checks = [
  {
    facade: 'packages/sdk/src/nestjs.ts',
    specifier: '@flektor-io/nestjs',
    source: 'packages/nestjs/src/index.ts',
    sourceCount: 155,
    sourceDigest:
      '78bb5decff48ec261b20e3b4fc04a410a072b46019e53f2a9cffd87823e22ee9',
  },
  {
    facade: 'packages/sdk/src/plugins.ts',
    specifier: '@flektor-io/plugins',
    source: 'packages/plugin-api/src/index.ts',
    sourceCount: 34,
    sourceDigest:
      'b09d3cc78f4eac4c8322c0ad30e3c885e50305eaa8b37e408fe7252fc0733d09',
  },
  {
    facade: 'packages/sdk/src/runtime.ts',
    specifier: '@flektor-io/contracts',
    source: 'packages/contracts/src/index.ts',
    sourceCount: 209,
    sourceDigest:
      '672a4986db16b70e3bf09d2c29b082c51d5b452abefa03b36d5f46a6c3c6f83c',
  },
];

function namedReExports(text, label, rejectExportStar = false) {
  if (rejectExportStar && /^\s*export\s+\*/m.test(text)) {
    throw new Error(
      `${label} uses export-star syntax; review the facade subset check`,
    );
  }

  const exports = [];
  const pattern = /export\s+(type\s+)?\{([^}]+)\}\s*from\s*(['"])([^'"]+)\3/g;
  for (const match of text.matchAll(pattern)) {
    const statementIsTypeOnly = Boolean(match[1]);
    for (const rawItem of match[2].split(',')) {
      const item = rawItem
        .replace(/\/\*[\s\S]*?\*\//g, '')
        .replace(/\/\/.*$/gm, '')
        .trim();
      if (!item) continue;

      const itemIsTypeOnly = statementIsTypeOnly || /^type\s+/.test(item);
      const names = item.replace(/^type\s+/, '').split(/\s+as\s+/);
      const importedName = names[0].trim();
      const exportedName = (names[1] ?? names[0]).trim();
      exports.push({
        importedName,
        exportedName,
        kind: itemIsTypeOnly ? 'type' : 'value',
        specifier: match[4],
      });
    }
  }
  return exports;
}

function inventoryDigest(exports) {
  const inventory = exports.map(
    ({ exportedName, kind }) => `${kind}:${exportedName}`,
  );
  return createHash('sha256').update(inventory.sort().join('\n')).digest('hex');
}

for (const check of checks) {
  const facadeText = await readFile(resolve(root, check.facade), 'utf8');
  const sourceText = await readFile(resolve(root, check.source), 'utf8');
  const sourceExports = namedReExports(sourceText, check.source, true);
  const sourceDigest = inventoryDigest(sourceExports);
  if (
    sourceExports.length !== check.sourceCount ||
    sourceDigest !== check.sourceDigest
  ) {
    throw new Error(
      `${check.source} exports changed; review the SDK facade subset before updating its inventory`,
    );
  }

  const sourceNames = new Set(
    sourceExports.map(({ exportedName }) => exportedName),
  );
  if (
    new RegExp(
      `^\\s*export\\s+\\*\\s+from\\s*['"]${check.specifier}['"]`,
      'm',
    ).test(facadeText)
  ) {
    throw new Error(
      `${check.facade} uses export-star syntax for ${check.specifier}`,
    );
  }

  const facadeExports = namedReExports(facadeText, check.facade).filter(
    ({ specifier }) => specifier === check.specifier,
  );
  const missing = facadeExports
    .filter(({ importedName }) => !sourceNames.has(importedName))
    .map(({ importedName }) => importedName);
  if (missing.length) {
    throw new Error(
      `${check.facade} reexports missing names from ${check.specifier}: ${missing.join(', ')}`,
    );
  }

  console.log(
    `${check.facade}: ${facadeExports.length} curated exports match ${sourceExports.length} source exports`,
  );
}
