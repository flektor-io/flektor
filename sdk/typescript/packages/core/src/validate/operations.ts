import { rustSchemaDiagnostics } from '@flektor-io/types';
import type { OperationCatalog } from '../catalog.js';
import { type Diagnostic, errorDiagnostic } from '../diagnostics.js';
import type { AuthoringDocument } from '../types/document.js';

export function validateOperationInput(
  node: AuthoringDocument['nodes'][number],
  catalog: OperationCatalog,
  path: string,
  diagnostics: Diagnostic[],
): void {
  const definition = catalog.get(node.operation);
  if (!definition?.inputSchema) return;
  try {
    const schemaJson = JSON.stringify(definition.inputSchema);
    const instanceJson = JSON.stringify(node.input ?? null);
    if (schemaJson === undefined || instanceJson === undefined)
      throw new TypeError('Operation input schema is not JSON serializable');
    const result = rustSchemaDiagnostics(schemaJson, instanceJson, path);
    for (const issue of result.diagnostics) {
      diagnostics.push(
        errorDiagnostic(
          issue.phase === 'schema'
            ? 'invalid_document'
            : 'operation_input_mismatch',
          issue.message,
          issue.phase === 'schema' ? `${path}/input` : issue.path,
        ),
      );
    }
  } catch (error) {
    diagnostics.push(
      errorDiagnostic(
        'invalid_document',
        error instanceof Error ? error.message : String(error),
        `${path}/input`,
      ),
    );
  }
}
