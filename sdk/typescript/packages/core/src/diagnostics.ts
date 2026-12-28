export type DiagnosticSeverity = 'error' | 'warning' | 'info';
export type DiagnosticSource = 'sdk_preflight' | 'engine';
export type ValidationLevel = 'structural' | 'catalog' | 'semantic';

export type AuthoringValidationOptions = {
  readonly level?: ValidationLevel;
  readonly allow?: readonly string[];
  readonly profile?: {
    readonly bindings?: readonly string[];
    readonly secrets?: readonly string[];
  };
};

export type DiagnosticOrigin = {
  readonly file: string;
  readonly line: number;
  readonly symbol?: string;
};

export type Diagnostic = {
  code: string;
  message: string;
  path?: string;
  subject?: string;
  expected?: string;
  actual?: string;
  reference?: string;
  suggestions?: string[];
  docs?: string;
  origin?: DiagnosticOrigin;
  severity: DiagnosticSeverity;
  source?: DiagnosticSource;
};

export type Report<T = unknown> = {
  value?: T;
  diagnostics: Diagnostic[];
  valid: boolean;
  structuralOnly?: boolean;
  levelsRun?: ValidationLevel[];
  compaction?: CompactionSummary;
};

export type CompactionSummary = {
  readonly foldableNodes: number;
  readonly chains: number;
  readonly nodesAfterFolding: number;
};

export type PreflightReport<T = unknown> = Report<T> & {
  readonly structuralOnly: true;
  readonly levelsRun: readonly ['structural'];
};

export function limitDiagnostic(
  code: string,
  measured: number,
  maximum: number,
  path: string,
): Diagnostic {
  return errorDiagnostic(
    code,
    `${code}: measured ${measured}, maximum ${maximum}`,
    path,
  );
}

export function errorDiagnostic(
  code: string,
  message: string,
  path?: string,
  metadata: Omit<Diagnostic, 'code' | 'message' | 'path' | 'severity'> = {},
): Diagnostic {
  return path === undefined
    ? { code, message, ...metadata, severity: 'error' }
    : { code, message, path, ...metadata, severity: 'error' };
}
