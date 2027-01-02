import { expect, test } from 'bun:test';
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = fileURLToPath(new URL('../../../../../../', import.meta.url));
const owners = {
  'session.ts': ['Flektor'],
  'families.ts': [
    'Workflows',
    'Executions',
    'Events',
    'PromiseOperations',
    'Activations',
    'Plugins',
    'Diagnostics',
  ],
  'schedules.ts': ['Schedules'],
  'runtime-api.ts': ['ExecutionHandle', 'NodeTestHandle'],
};

/** Inspect declarations, including erased interfaces and computed disposal methods. */
class PublicSessionSurface {
  readonly declarations = new Map<string, string[]>();
  private readonly publicPropertyOwners = new Set(['root.Flektor']);

  private record(
    kind: string,
    owner: string,
    name: string,
    source: ts.Node,
  ): void {
    const location = source.getSourceFile().fileName;
    const normalizedLocation = location.replaceAll('\\', '/');
    const normalizedRoot = root.replaceAll('\\', '/');
    if (
      !normalizedLocation.startsWith(normalizedRoot) ||
      normalizedLocation.includes('/node_modules/')
    )
      return;
    const key = `${kind}:${owner}:${name}`;
    this.declarations.set(key, [
      'typescript',
      kind,
      owner,
      name,
      location.slice(root.length),
      `integration.${owner ? `${owner}.` : ''}${name}`,
      `surface.typescript.${owner ? `${owner}.` : ''}${name}`,
    ]);
  }

  inspect(): Set<string> {
    const configPath = `${root}sdk/typescript/packages/sdk/tsconfig.json`;
    const config = ts.readConfigFile(configPath, ts.sys.readFile);
    const parsed = ts.parseJsonConfigFileContent(
      config.config,
      ts.sys,
      `${root}sdk/typescript/packages/sdk`,
    );
    const program = ts.createProgram(parsed.fileNames, parsed.options);
    const checker = program.getTypeChecker();
    const surface = new Set<string>();
    for (const [file, names] of Object.entries(owners)) {
      const source = program.getSourceFile(
        `${root}sdk/typescript/packages/sdk/src/${file}`,
      );
      if (!source) throw new Error(`Missing session source: ${file}`);
      const module = checker.getSymbolAtLocation(source);
      if (!module) throw new Error(`Missing module symbol: ${file}`);
      const exports = checker.getExportsOfModule(module);
      for (const owner of names) {
        let symbol = exports.find((candidate) => candidate.name === owner);
        if (!symbol) throw new Error(`Missing public session type: ${owner}`);
        if (symbol.flags & ts.SymbolFlags.Alias)
          symbol = checker.getAliasedSymbol(symbol);
        const declaration = symbol.declarations?.[0];
        if (!declaration)
          throw new Error(`Missing session declaration: ${owner}`);
        surface.add(`type::${owner}`);
        this.record('type', '', owner, declaration);
        const types = [checker.getDeclaredTypeOfSymbol(symbol)];
        if (ts.isClassDeclaration(declaration)) {
          types.push(checker.getTypeOfSymbolAtLocation(symbol, declaration));
        }
        for (const type of types) {
          for (const property of checker.getPropertiesOfType(type)) {
            const declarations = property.declarations ?? [];
            if (
              declarations.some(
                (item) =>
                  ts.canHaveModifiers(item) &&
                  ts
                    .getModifiers(item)
                    ?.some(
                      (modifier) =>
                        modifier.kind === ts.SyntaxKind.PrivateKeyword ||
                        modifier.kind === ts.SyntaxKind.ProtectedKeyword,
                    ),
              )
            )
              continue;
            const member = declarations[0];
            if (!member) continue;
            const callable =
              ts.isMethodDeclaration(member) ||
              ts.isMethodSignature(member) ||
              checker
                .getNonNullableType(
                  checker.getTypeOfSymbolAtLocation(property, member),
                )
                .getCallSignatures().length > 0;
            if (!callable && !this.publicPropertyOwners.has(owner)) continue;
            const name =
              property.name.startsWith('__@') && 'name' in member
                ? (member.name as ts.Node).getText()
                : property.name;
            const kind = callable ? 'method' : 'property';
            this.record(kind, owner, name, member);
          }
        }
      }
    }
    const manifest = JSON.parse(
      readFileSync(`${root}sdk/typescript/packages/sdk/package.json`, 'utf8'),
    );
    for (const [entrypoint, routes] of Object.entries(manifest.exports)) {
      const basename = (routes as { types: string }).types
        .split('/')
        .at(-1)
        ?.replace(/\.d\.ts$/, '.ts');
      const source = program.getSourceFile(
        `${root}sdk/typescript/packages/sdk/src/${basename}`,
      );
      if (!source)
        throw new Error(`Missing public SDK entrypoint: ${entrypoint}`);
      const module = checker.getSymbolAtLocation(source);
      if (!module)
        throw new Error(`Missing public module symbol: ${entrypoint}`);
      for (const exported of checker.getExportsOfModule(module)) {
        const symbol =
          exported.flags & ts.SymbolFlags.Alias
            ? checker.getAliasedSymbol(exported)
            : exported;
        const declaration = symbol.declarations?.[0];
        if (!declaration)
          throw new Error(
            `Missing exported declaration: ${entrypoint}.${exported.name}`,
          );
        const owner = `${entrypoint === '.' ? 'root' : entrypoint.slice(2)}.${exported.name}`;
        const isFunction = symbol.flags & ts.SymbolFlags.Function;
        const isType =
          symbol.flags &
          (ts.SymbolFlags.Class |
            ts.SymbolFlags.Interface |
            ts.SymbolFlags.TypeAlias |
            ts.SymbolFlags.Enum);
        if (!isFunction && !isType) continue;
        this.record(isFunction ? 'function' : 'type', '', owner, declaration);
        if (!isType) continue;
        const types = [checker.getDeclaredTypeOfSymbol(symbol)];
        if (symbol.flags & ts.SymbolFlags.Class)
          types.push(checker.getTypeOfSymbolAtLocation(symbol, declaration));
        for (const type of types) {
          for (const property of checker.getPropertiesOfType(type)) {
            const member = property.declarations?.[0];
            if (!member) continue;
            if (
              ts.canHaveModifiers(member) &&
              ts
                .getModifiers(member)
                ?.some(
                  (modifier) =>
                    modifier.kind === ts.SyntaxKind.PrivateKeyword ||
                    modifier.kind === ts.SyntaxKind.ProtectedKeyword,
                )
            )
              continue;
            const callable =
              ts.isMethodDeclaration(member) ||
              ts.isMethodSignature(member) ||
              checker
                .getNonNullableType(
                  checker.getTypeOfSymbolAtLocation(property, member),
                )
                .getCallSignatures().length > 0;
            if (!callable && !this.publicPropertyOwners.has(owner)) continue;
            const name =
              property.name.startsWith('__@') && 'name' in member
                ? (member.name as ts.Node).getText()
                : property.name;
            const kind = callable ? 'method' : 'property';
            this.record(kind, owner, name, member);
          }
        }
      }
    }
    for (const key of this.declarations.keys()) surface.add(key);
    return surface;
  }
}

test('public session surface matches the current inventory', () => {
  // Arrange
  const inventory = JSON.parse(
    readFileSync(
      `${root}sdk/metadata/inventory/session-inventory.json`,
      'utf8',
    ),
  );
  const expected = new Set<string>(
    inventory.currentSurface.rows
      .filter((row: string[]) => row[0] === 'typescript')
      .map((row: string[]) => `${row[1]}:${row[2]}:${row[3]}`),
  );

  // Act
  const inspector = new PublicSessionSurface();
  const actual = inspector.inspect();
  const output = process.env.FLEKTOR_SESSION_SURFACE_OUTPUT;
  if (output)
    writeFileSync(
      output,
      `${JSON.stringify([...inspector.declarations.values()])}\n`,
    );
  const unlisted = [...actual].filter((symbol) => !expected.has(symbol));
  const missing = [...expected].filter((symbol) => !actual.has(symbol));

  // Assert
  expect(actual.size).toBeGreaterThan(Object.values(owners).flat().length);
  expect({ unlisted, missing }).toEqual({ unlisted: [], missing: [] });
});

test('rfc020_12b exposes archive from the installed session facade', () => {
  // Arrange
  const inspector = new PublicSessionSurface();

  // Act
  const actual = inspector.inspect();

  // Assert
  expect(actual.has('property:root.Flektor:archive')).toBe(true);
  expect(actual.has('property:runtime.Worker:archive')).toBe(false);
});

test('optional public adapter methods remain in the inspected surface', () => {
  // Arrange
  const inspector = new PublicSessionSurface();

  // Act
  const actual = inspector.inspect();

  // Assert
  expect(actual.has('method:runtime.ExecutionStore:capabilities')).toBe(true);
  expect(actual.has('method:runtime.JobQueue:control')).toBe(true);
});
