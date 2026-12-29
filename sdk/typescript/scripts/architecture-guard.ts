import ts from 'typescript';

export class TypeScriptDependencyGuard {
  constructor(
    private readonly packageNames: ReadonlySet<string>,
    private readonly allowed: Readonly<Record<string, ReadonlySet<string>>>,
  ) {}

  inspectSource(
    packageName: string,
    sourcePath: string,
    content: string,
  ): string[] {
    const violations: string[] = [];
    for (const match of content.matchAll(
      /from\s+['"]@flektor-io\/([^'"]+)['"]/g,
    )) {
      const dependency = match[1]?.split('/')[0];
      if (
        dependency &&
        this.packageNames.has(dependency) &&
        !this.allowed[packageName]?.has(dependency)
      )
        violations.push(`${packageName}: ${dependency} (${sourcePath})`);
    }
    return violations;
  }
}

export class TypeScriptImportGraphGuard {
  constructor(
    private readonly resolveModule: (
      moduleSpecifier: string,
      containingFile: string,
    ) => string | undefined,
    private readonly readSource: (sourcePath: string) => string | undefined,
    private readonly isForbiddenModule: (sourcePath: string) => boolean,
  ) {}

  inspectEntrypoints(entrypoints: readonly string[]): string[] {
    const violations: string[] = [];
    for (const entrypoint of entrypoints) {
      const pending: Array<{ path: string; chain: string[] }> = [
        { path: entrypoint, chain: [entrypoint] },
      ];
      const visited = new Set<string>();
      for (let index = 0; index < pending.length; index += 1) {
        const current = pending[index];
        if (!current || visited.has(current.path)) continue;
        visited.add(current.path);
        if (this.isForbiddenModule(current.path)) {
          violations.push(
            `${entrypoint} reaches forbidden module: ${current.chain.join(' -> ')}`,
          );
        }

        const content = this.readSource(current.path);
        if (content === undefined) continue;
        for (const specifier of this.moduleSpecifiers(current.path, content)) {
          const resolved = this.resolveModule(specifier, current.path);
          if (resolved !== undefined && !visited.has(resolved))
            pending.push({
              path: resolved,
              chain: [...current.chain, resolved],
            });
        }
      }
    }
    return violations;
  }

  private moduleSpecifiers(sourcePath: string, content: string): string[] {
    const sourceFile = ts.createSourceFile(
      sourcePath,
      content,
      ts.ScriptTarget.Latest,
      true,
      sourcePath.endsWith('.tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS,
    );
    const specifiers = new Set<string>();
    for (const statement of sourceFile.statements) {
      if (
        ts.isImportDeclaration(statement) &&
        this.hasRuntimeImport(statement.importClause)
      )
        this.addStringLiteral(specifiers, statement.moduleSpecifier);
      if (ts.isExportDeclaration(statement) && this.hasRuntimeExport(statement))
        this.addStringLiteral(specifiers, statement.moduleSpecifier);
      if (
        ts.isImportEqualsDeclaration(statement) &&
        ts.isExternalModuleReference(statement.moduleReference)
      )
        this.addStringLiteral(specifiers, statement.moduleReference.expression);
    }
    const visit = (node: ts.Node): void => {
      if (
        ts.isCallExpression(node) &&
        node.arguments.length === 1 &&
        ts.isStringLiteral(node.arguments[0]) &&
        (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
          (ts.isIdentifier(node.expression) &&
            node.expression.text === 'require'))
      )
        specifiers.add(node.arguments[0].text);
      ts.forEachChild(node, visit);
    };
    visit(sourceFile);
    return [...specifiers];
  }

  private hasRuntimeImport(clause: ts.ImportClause | undefined): boolean {
    if (clause === undefined) return true;
    if (clause.isTypeOnly) return false;
    const bindings = clause.namedBindings;
    if (clause.name !== undefined || bindings === undefined) return true;
    if (ts.isNamespaceImport(bindings)) return true;
    return bindings.elements.some((element) => !element.isTypeOnly);
  }

  private hasRuntimeExport(statement: ts.ExportDeclaration): boolean {
    if (statement.isTypeOnly) return false;
    const bindings = statement.exportClause;
    if (bindings === undefined || ts.isNamespaceExport(bindings)) return true;
    return bindings.elements.some((element) => !element.isTypeOnly);
  }

  private addStringLiteral(
    specifiers: Set<string>,
    value: ts.Expression | undefined,
  ): void {
    if (value !== undefined && ts.isStringLiteral(value))
      specifiers.add(value.text);
  }
}
