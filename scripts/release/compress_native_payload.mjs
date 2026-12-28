import { readFile, writeFile } from 'node:fs/promises';
import { brotliCompress, brotliDecompressSync, constants } from 'node:zlib';
import { promisify } from 'node:util';

const compress = promisify(brotliCompress);
const pairs = process.argv.slice(2);
if (pairs.length === 0 || pairs.length % 2 !== 0) {
  throw new Error('expected input/output path pairs');
}

const parameters = {
  [constants.BROTLI_PARAM_QUALITY]: 11,
  [constants.BROTLI_PARAM_LGWIN]: 24,
};

await Promise.all(
  Array.from({ length: pairs.length / 2 }, async (_, index) => {
    const inputPath = pairs[index * 2];
    const outputPath = pairs[index * 2 + 1];
    const input = await readFile(inputPath);
    const compressed = await compress(input, { params: parameters });
    const restored = brotliDecompressSync(compressed, {
      maxOutputLength: input.byteLength,
    });
    if (!restored.equals(input)) {
      throw new Error(`Brotli verification failed for ${inputPath}`);
    }
    await writeFile(outputPath, compressed, { flag: 'w' });
  }),
);
