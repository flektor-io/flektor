export type DiagnosticSeverity = 'error' | 'warning' | 'info';

export type Diagnostic = {
  code: string;
  message: string;
  path?: string;
  subject?: string;
  expected?: string;
  actual?: string;
  reference?: string;
  severity: DiagnosticSeverity;
};

export type Report<T = unknown> = {
  value?: T;
  diagnostics: Diagnostic[];
  valid: boolean;
};
