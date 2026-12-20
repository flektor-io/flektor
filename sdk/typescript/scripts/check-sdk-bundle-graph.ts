import { existsSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';

class SdkBundleGraphChecker {
  private readonly visited = new Set<string>();
  private readonly violations: string[] = [];

  constructor(private readonly bundleRoot: string) {}

  check(): void {
    for (const entry of ['index.js', 'kernel.js', 'host.js']) {
      const path = resolve(this.bundleRoot, entry);
      if (!existsSync(path))
        throw new Error(`SDK bundle entry is missing: ${entry}`);
      this.visit(path, entry);
    }
    if (this.violations.length)
      throw new Error(
        `Generic SDK bundle reaches NestJS modules:\n${this.violations.join('\n')}`,
      );
    this.checkEagerRootImports(
      resolve(this.bundleRoot, 'index.js'),
      'index.js',
    );
    process.stdout.write(
      'Generic SDK ESM bundle keeps NestJS and native bridge modules out of eager root imports\n',
    );
  }

  private visit(path: string, entry: string): void {
    if (this.visited.has(path)) return;
    this.visited.add(path);
    const source = readFileSync(path, 'utf8');
    for (const specifier of this.imports(source)) {
      if (this.isNestImport(specifier)) {
        this.violations.push(`${entry}: ${specifier} (${path})`);
        continue;
      }
      if (!specifier.startsWith('.')) continue;
      const target = this.resolveImport(path, specifier);
      if (target === undefined)
        throw new Error(
          `SDK bundle has an unresolved local import: ${specifier} (${path})`,
        );
      this.visit(target, entry);
    }
  }

  private imports(source: string): string[] {
    const imports = new Set<string>();
    const patterns = [
      /\bfrom\s*['"]([^'"]+)['"]/g,
      /\bimport\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
      /\bimport\s+['"]([^'"]+)['"]/g,
      /\brequire\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
    ];
    for (const pattern of patterns)
      for (const match of source.matchAll(pattern))
        if (match[1] !== undefined) imports.add(match[1]);
    return [...imports];
  }

  private checkEagerRootImports(path: string, entry: string): void {
    const visited = new Set<string>();
    const pending = [path];
    const violations: string[] = [];
    while (pending.length > 0) {
      const current = pending.pop();
      if (current === undefined || visited.has(current)) continue;
      visited.add(current);
      const source = readFileSync(current, 'utf8');
      for (const specifier of this.staticImports(source)) {
        if (this.isNativeBridgeImport(specifier)) {
          violations.push(`${specifier} (${current})`);
          continue;
        }
        if (!specifier.startsWith('.')) continue;
        const target = this.resolveImport(current, specifier);
        if (target === undefined)
          throw new Error(
            `SDK root has an unresolved eager import: ${specifier} (${current})`,
          );
        pending.push(target);
      }
    }
    if (violations.length > 0)
      throw new Error(
        `SDK ${entry} eagerly loads native bridge modules:\n${violations.join('\n')}`,
      );
  }

  private staticImports(source: string): string[] {
    const imports = new Set<string>();
    const eagerSource = source.replace(
      /Promise\.resolve\(\)\.then\(\(\)\s*=>\s*require\(\s*['"][^'"]+['"]\s*\)\)/g,
      '',
    );
    const patterns = [
      /\bfrom\s*['"]([^'"]+)['"]/g,
      /\bimport\s+['"]([^'"]+)['"]/g,
      /\brequire\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
    ];
    for (const pattern of patterns)
      for (const match of eagerSource.matchAll(pattern))
        if (match[1] !== undefined) imports.add(match[1]);
    return [...imports];
  }

  private isNativeBridgeImport(specifier: string): boolean {
    return (
      specifier === 'koffi' ||
      /(^|\/)(?:native-host|native-bridge|ffi)(?:\/|\.|$)/i.test(specifier)
    );
  }

  private isNestImport(specifier: string): boolean {
    return (
      specifier === '@flektor-io/nestjs' ||
      specifier.startsWith('@nestjs/') ||
      /(^|\/)nestjs(\/|$)/.test(specifier)
    );
  }

  private resolveImport(
    parentPath: string,
    specifier: string,
  ): string | undefined {
    const base = resolve(dirname(parentPath), specifier);
    for (const candidate of [
      base,
      `${base}.js`,
      `${base}.mjs`,
      resolve(base, 'index.js'),
    ])
      if (existsSync(candidate)) return candidate;
    return undefined;
  }
}

new SdkBundleGraphChecker(
  resolve(import.meta.dirname, '../packages/sdk/dist'),
).check();
