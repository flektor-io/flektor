import { createRequire } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  installRustEngineUtilities,
  type RustEngineUtilities,
} from '@flektor-io/types';

type CompleteEngineUtilities = Required<RustEngineUtilities>;

const entryUrl =
  typeof __filename === 'string'
    ? pathToFileURL(__filename)
    : new URL(import.meta.url);
const requireFromSdk = createRequire(entryUrl);
let loadedUtilities: CompleteEngineUtilities | undefined;

function utilities(): CompleteEngineUtilities {
  if (loadedUtilities !== undefined) return loadedUtilities;
  const moduleUrl = new URL('./wasm/flektor_sdk_shared_core_wasm.js', entryUrl);
  loadedUtilities = requireFromSdk(
    fileURLToPath(moduleUrl),
  ) as CompleteEngineUtilities;
  return loadedUtilities;
}

function authoringUtilities(): {
  compare_definitions(
    baseJson: string,
    targetJson: string,
    optionsJson: string,
  ): string;
  analyze_decision_table_coverage(assetJson: string): string;
} {
  const moduleUrl = new URL(
    './wasm/decision-table/flektor_decision_table_wasm.js',
    entryUrl,
  );
  return requireFromSdk(fileURLToPath(moduleUrl)) as {
    compare_definitions(
      baseJson: string,
      targetJson: string,
      optionsJson: string,
    ): string;
    analyze_decision_table_coverage(assetJson: string): string;
  };
}

installRustEngineUtilities({
  validate_authoring_document: (documentJson) =>
    utilities().validate_authoring_document(documentJson),
  compare_definitions: (baseJson, targetJson, optionsJson) =>
    authoringUtilities().compare_definitions(baseJson, targetJson, optionsJson),
  analyze_decision_table_coverage: (assetJson) => {
    return authoringUtilities().analyze_decision_table_coverage(assetJson);
  },
  validate_authoring_semantic: (documentJson, catalogJson, profileJson) =>
    utilities().validate_authoring_semantic(
      documentJson,
      catalogJson,
      profileJson,
    ),
  validate_authoring_semantic_with_options: (
    documentJson,
    catalogJson,
    profileJson,
    allowJson,
  ) =>
    utilities().validate_authoring_semantic_with_options(
      documentJson,
      catalogJson,
      profileJson,
      allowJson,
    ),
  validate_json_schema: (schemaJson, instanceJson, basePath) =>
    utilities().validate_json_schema(schemaJson, instanceJson, basePath),
  sha256_hex: (bytes) => utilities().sha256_hex(bytes),
  parse_yaml_strict: (yaml) => utilities().parse_yaml_strict(yaml),
  emit_yaml: (json) => utilities().emit_yaml(json),
});
