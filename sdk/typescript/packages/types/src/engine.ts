export type RustEngineUtilities = {
  validate_authoring_document(documentJson: string): string;
  compare_definitions(
    baseJson: string,
    targetJson: string,
    optionsJson: string,
  ): string;
  analyze_decision_table_coverage?(assetJson: string): string;
  validate_authoring_semantic?(
    documentJson: string,
    catalogJson: string,
    profileJson: string,
  ): string;
  validate_authoring_semantic_with_options?(
    documentJson: string,
    catalogJson: string,
    profileJson: string,
    allowJson: string,
  ): string;
  validate_json_schema(
    schemaJson: string,
    instanceJson: string,
    basePath: string,
  ): string;
  sha256_hex(bytes: Uint8Array): string;
  parse_yaml_strict?(yaml: string): string;
  emit_yaml?(json: string): string;
};

export class RustEngineUtilityError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = 'RustEngineUtilityError';
  }
}

let installedUtilities: RustEngineUtilities | undefined;

export function installRustEngineUtilities(
  utilities: RustEngineUtilities,
): boolean {
  if (installedUtilities !== undefined) return false;
  installedUtilities = utilities;
  return true;
}

export function rustEngineUtilities(): RustEngineUtilities {
  if (installedUtilities === undefined)
    throw new RustEngineUtilityError(
      'WASM_ENGINE_UNAVAILABLE',
      'The Rust Wasm authoring engine has not been initialized',
    );
  return installedUtilities;
}

export function engineValue<T>(responseJson: string): T {
  let response: unknown;
  try {
    response = JSON.parse(responseJson) as unknown;
  } catch (cause) {
    throw new RustEngineUtilityError(
      'WASM_UTILITY_RESPONSE_INVALID',
      cause instanceof Error
        ? cause.message
        : 'Wasm utility response is invalid',
    );
  }
  if (
    response === null ||
    typeof response !== 'object' ||
    Array.isArray(response) ||
    !('contractVersion' in response) ||
    !('ok' in response) ||
    typeof response.contractVersion !== 'string' ||
    typeof response.ok !== 'boolean'
  )
    throw new RustEngineUtilityError(
      'WASM_UTILITY_RESPONSE_INVALID',
      'Wasm utility response is invalid',
    );
  if (response.contractVersion !== '1.0.0')
    throw new RustEngineUtilityError(
      'WASM_UTILITY_VERSION_UNSUPPORTED',
      'Wasm utility contract version is unsupported',
    );
  if (response.ok) {
    if (!('value' in response))
      throw new RustEngineUtilityError(
        'WASM_UTILITY_RESPONSE_INVALID',
        'Wasm utility success response has no value',
      );
    return response.value as T;
  }
  if (
    !('error' in response) ||
    response.error === null ||
    typeof response.error !== 'object' ||
    !('code' in response.error) ||
    !('message' in response.error) ||
    typeof response.error.code !== 'string' ||
    typeof response.error.message !== 'string'
  )
    throw new RustEngineUtilityError(
      'WASM_UTILITY_RESPONSE_INVALID',
      'Wasm utility error response is invalid',
    );
  throw new RustEngineUtilityError(response.error.code, response.error.message);
}

export function rustAuthoringDiagnostics(documentJson: string): {
  valid: boolean;
  diagnostics: readonly Record<string, unknown>[];
} {
  return engineValue<{
    valid: boolean;
    diagnostics: readonly Record<string, unknown>[];
  }>(rustEngineUtilities().validate_authoring_document(documentJson));
}

export function rustAuthoringSemanticDiagnostics(
  documentJson: string,
  catalogJson = '',
  profileJson = '',
  options: { readonly allow?: readonly string[] } = {},
): {
  valid: boolean;
  diagnostics: readonly Record<string, unknown>[];
  levelsRun: readonly string[];
  compaction?: {
    readonly foldableNodes: number;
    readonly chains: number;
    readonly nodesAfterFolding: number;
  };
} {
  const utilities = rustEngineUtilities();
  const validateWithOptions =
    utilities.validate_authoring_semantic_with_options;
  const validate = utilities.validate_authoring_semantic;
  const allow = options.allow ?? [];
  const response =
    validateWithOptions !== undefined
      ? validateWithOptions(
          documentJson,
          catalogJson,
          profileJson,
          JSON.stringify(allow),
        )
      : validate?.(documentJson, catalogJson, profileJson);
  if (response === undefined)
    throw new RustEngineUtilityError(
      'WASM_SEMANTIC_VALIDATION_UNAVAILABLE',
      'The Rust Wasm build does not expose semantic authoring validation',
    );
  const result = engineValue<{
    valid: boolean;
    diagnostics: readonly Record<string, unknown>[];
    levelsRun: readonly string[];
    compaction?: {
      readonly foldableNodes: number;
      readonly chains: number;
      readonly nodesAfterFolding: number;
    };
  }>(response);
  if (validateWithOptions !== undefined || allow.length === 0) return result;
  const diagnostics = result.diagnostics.filter(
    (diagnostic) =>
      !(
        diagnostic.severity === 'warning' &&
        typeof diagnostic.code === 'string' &&
        allow.includes(diagnostic.code)
      ),
  );
  const hasCompactionWarnings = diagnostics.some(
    (diagnostic) =>
      (typeof diagnostic.code === 'string' &&
        diagnostic.code.startsWith('foldable_')) ||
      diagnostic.code === 'condition_only_node',
  );
  const filteredResult = { ...result, diagnostics };
  if (!hasCompactionWarnings) delete filteredResult.compaction;
  return filteredResult;
}

export function rustSchemaDiagnostics(
  schemaJson: string,
  instanceJson: string,
  basePath: string,
): {
  valid: boolean;
  truncated?: boolean;
  diagnostics: readonly {
    phase: 'schema' | 'instance';
    code: string;
    path: string;
    message: string;
  }[];
} {
  return engineValue<{
    valid: boolean;
    truncated?: boolean;
    diagnostics: readonly {
      phase: 'schema' | 'instance';
      code: string;
      path: string;
      message: string;
    }[];
  }>(
    rustEngineUtilities().validate_json_schema(
      schemaJson,
      instanceJson,
      basePath,
    ),
  );
}

export function rustParseYaml(yaml: string): unknown {
  const parse = rustEngineUtilities().parse_yaml_strict;
  if (parse === undefined)
    throw new RustEngineUtilityError(
      'YAML_UNAVAILABLE',
      'The Rust Wasm build does not include YAML support',
    );
  return engineValue<unknown>(parse(yaml));
}

export function rustEmitYaml(json: string): string {
  const emit = rustEngineUtilities().emit_yaml;
  if (emit === undefined)
    throw new RustEngineUtilityError(
      'YAML_UNAVAILABLE',
      'The Rust Wasm build does not include YAML support',
    );
  return engineValue<string>(emit(json));
}
