import { type Diagnostic, errorDiagnostic } from '../diagnostics.js';
import type { JsonValue } from '../types/json.js';

export function collectConditionDiagnostics(
  value: JsonValue | undefined,
  path: string,
  ids: Set<string>,
  diagnostics: Diagnostic[],
): void {
  if (value === undefined) return;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    diagnostics.push(errorDiagnostic('invalid_on', 'Invalid condition', path));
    return;
  }
  const keys = ['event', 'all', 'any'].filter((key) => key in value);
  if (keys.length !== 1) {
    diagnostics.push(
      errorDiagnostic('invalid_on', 'Condition must contain one variant', path),
    );
    return;
  }
  if ('event' in value) {
    const event = value.event;
    if (typeof event !== 'object' || event === null || Array.isArray(event)) {
      diagnostics.push(
        errorDiagnostic(
          'invalid_on',
          'Invalid event condition',
          `${path}/event`,
        ),
      );
      return;
    }
    const name = event.name;
    if (typeof name !== 'string') {
      diagnostics.push(
        errorDiagnostic(
          'invalid_on',
          'Event condition requires an event name',
          `${path}/event/name`,
        ),
      );
      return;
    }
    const match = /^node\.([^.]+)\.(succeeded|failed|skipped)$/.exec(name);
    if (match && !ids.has(match[1] ?? ''))
      diagnostics.push(
        errorDiagnostic(
          'unknown_event_node',
          `Unknown node in event: ${name}`,
          `${path}/event/name`,
        ),
      );
    return;
  }
  const key = 'all' in value ? 'all' : 'any';
  const children = value[key];
  if (!Array.isArray(children) || children.length === 0) {
    diagnostics.push(
      errorDiagnostic(
        'empty_on_combinator',
        `${key} condition requires at least one child`,
        `${path}/${key}`,
      ),
    );
    return;
  }
  children.forEach((child, index) => {
    collectConditionDiagnostics(
      child,
      `${path}/${key}/${index}`,
      ids,
      diagnostics,
    );
  });
}
