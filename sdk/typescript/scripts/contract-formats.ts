import type Ajv2020 from 'ajv/dist/2020.js';
import fastUri from 'fast-uri';

export namespace ContractFormats {
  const registeredFormats = new Set(['date-time', 'uri']);
  const annotationOnlyFormats = new Map<string, string>();

  export function register(ajv: Ajv2020): void {
    ajv.addFormat('uri', {
      type: 'string',
      validate: (value: string) => Rfc3986Uri.isValid(value),
    });
    ajv.addFormat('date-time', {
      type: 'string',
      validate: (value: string) => Rfc3339DateTime.isValid(value),
    });
  }

  export function collect(schema: unknown): Set<string> {
    const formats = new Set<string>();
    const visited = new WeakSet<object>();
    collectInto(schema, formats, visited);
    return formats;
  }

  export function assertKnown(schemas: Iterable<unknown>): void {
    const unknownFormats = new Set<string>();

    for (const schema of schemas)
      for (const format of collect(schema)) {
        if (registeredFormats.has(format)) continue;
        if (annotationOnlyFormats.get(format)?.trim()) continue;
        unknownFormats.add(format);
      }

    if (unknownFormats.size > 0)
      throw new Error(
        `Unknown JSON Schema formats: ${[...unknownFormats].sort().join(', ')}`,
      );
  }

  export function logger(): ContractFormatLogger {
    return new ContractFormatLogger();
  }

  function collectInto(
    value: unknown,
    formats: Set<string>,
    visited: WeakSet<object>,
  ): void {
    if (typeof value !== 'object' || value === null || visited.has(value))
      return;
    visited.add(value);

    if (Array.isArray(value)) {
      for (const entry of value) collectInto(entry, formats, visited);
      return;
    }

    const schema = value as Record<string, unknown>;
    if (typeof schema.format === 'string') formats.add(schema.format);
    for (const entry of Object.values(schema))
      collectInto(entry, formats, visited);
  }
}

export namespace Rfc3339DateTime {
  export function isValid(value: string): boolean {
    if (value.length < 20) return false;

    const year = readDigits(value, 0, 4);
    const month = readDigits(value, 5, 2);
    const day = readDigits(value, 8, 2);
    const hour = readDigits(value, 11, 2);
    const minute = readDigits(value, 14, 2);
    const second = readDigits(value, 17, 2);

    if (
      year === undefined ||
      month === undefined ||
      day === undefined ||
      hour === undefined ||
      minute === undefined ||
      second === undefined ||
      value.charAt(4) !== '-' ||
      value.charAt(7) !== '-' ||
      value.charAt(10) !== 'T' ||
      value.charAt(13) !== ':' ||
      value.charAt(16) !== ':' ||
      !isValidDate(year, month, day) ||
      hour > 23 ||
      minute > 59 ||
      second > 60
    )
      return false;

    let index = 19;
    if (value.charAt(index) === '.') {
      index += 1;
      const fractionStart = index;
      while (isDigit(value.charCodeAt(index))) index += 1;
      if (index === fractionStart) return false;
    }

    if (value.charAt(index) === 'Z') return index + 1 === value.length;
    if (value.charAt(index) !== '+' && value.charAt(index) !== '-')
      return false;
    if (value.charAt(index + 3) !== ':') return false;

    const offsetHour = readDigits(value, index + 1, 2);
    const offsetMinute = readDigits(value, index + 4, 2);
    return (
      offsetHour !== undefined &&
      offsetMinute !== undefined &&
      offsetHour <= 23 &&
      offsetMinute <= 59 &&
      index + 6 === value.length
    );
  }

  function isValidDate(year: number, month: number, day: number): boolean {
    if (month < 1 || month > 12 || day < 1) return false;
    return day <= daysInMonth(year, month);
  }

  function daysInMonth(year: number, month: number): number {
    switch (month) {
      case 2:
        return isLeapYear(year) ? 29 : 28;
      case 4:
      case 6:
      case 9:
      case 11:
        return 30;
      default:
        return 31;
    }
  }

  function isLeapYear(year: number): boolean {
    return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  }

  function readDigits(
    value: string,
    start: number,
    length: number,
  ): number | undefined {
    let result = 0;
    for (let index = start; index < start + length; index += 1) {
      const digit = value.charCodeAt(index) - 48;
      if (digit < 0 || digit > 9) return undefined;
      result = result * 10 + digit;
    }
    return result;
  }

  function isDigit(value: number): boolean {
    return value >= 48 && value <= 57;
  }
}

export namespace Rfc3986Uri {
  const delimiters = ":/?#[]@!$&'()*+,;=";

  export function isValid(value: string): boolean {
    if (value.length === 0 || !hasValidCharacters(value)) return false;

    try {
      const parsed = fastUri.parse(value);
      return (
        parsed.error === undefined &&
        typeof parsed.scheme === 'string' &&
        parsed.scheme.length > 0
      );
    } catch {
      return false;
    }
  }

  function hasValidCharacters(value: string): boolean {
    for (let index = 0; index < value.length; index += 1) {
      const character = value.charAt(index);
      const code = value.charCodeAt(index);

      if (character === '%') {
        if (
          index + 2 >= value.length ||
          !isHexDigit(value.charCodeAt(index + 1)) ||
          !isHexDigit(value.charCodeAt(index + 2))
        )
          return false;
        index += 2;
        continue;
      }

      if (
        isAlphaNumeric(code) ||
        '-._~'.includes(character) ||
        delimiters.includes(character)
      )
        continue;
      return false;
    }
    return true;
  }

  function isAlphaNumeric(code: number): boolean {
    return (
      (code >= 48 && code <= 57) ||
      (code >= 65 && code <= 90) ||
      (code >= 97 && code <= 122)
    );
  }

  function isHexDigit(code: number): boolean {
    return (
      (code >= 48 && code <= 57) ||
      (code >= 65 && code <= 70) ||
      (code >= 97 && code <= 102)
    );
  }
}

export class ContractFormatLogger {
  log(..._values: unknown[]): void {}

  warn(...values: unknown[]): void {
    const message = values.map(String).join(' ');
    if (message.includes('unknown format'))
      throw new Error(`Ajv emitted an unknown-format warning: ${message}`);
  }

  error(..._values: unknown[]): void {}
}
