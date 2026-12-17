import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type DateFormatOptions = {
  value: ValueExpr;
  format: ValueExpr;
};

export type DateParseOptions = {
  value: ValueExpr;
  format: ValueExpr;
};

export type DayOfWeekOptions = {
  value: ValueExpr;
};

export type DaysInMonthOptions = {
  value: ValueExpr;
};

export const operatorCatalogPart07 = [
  {
    "argumentKinds": [],
    "example": {
      "$dateFormat": {
        "format": "DD/MM/YYYY",
        "value": {
          "__flektor_date": "2025-01-02"
        }
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "format"
      }
    ],
    "introducedIn": 2,
    "name": "$dateFormat",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "format"
      ]
    },
    "summary": "Formats a tagged date or YYYY-MM-DD string using a supported date pattern."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dateParse": {
        "format": "YYYY-MM-DD",
        "value": "2025-01-02"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "format"
      }
    ],
    "introducedIn": 2,
    "name": "$dateParse",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "format"
      ]
    },
    "summary": "Parses a string into a tagged date."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dayOfWeek": {
        "value": "2025-01-06"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$dayOfWeek",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value"
      ]
    },
    "summary": "Returns the ISO weekday number from 1 (Monday) through 7 (Sunday)."
  },
  {
    "argumentKinds": [],
    "example": {
      "$daysInMonth": {
        "value": "2024-02-01"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$daysInMonth",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value"
      ]
    },
    "summary": "Returns the number of days in the calendar month."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$default": [
        null,
        "fallback"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$default",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns the fallback only when the first value is null."
  }
] as const;

export const exprPart07 = {
  dateFormat: (options: DateFormatOptions) => ({ $dateFormat: options } as Expression),
  dateParse: (options: DateParseOptions) => ({ $dateParse: options } as Expression),
  dayOfWeek: (options: DayOfWeekOptions) => ({ $dayOfWeek: options } as Expression),
  daysInMonth: (options: DaysInMonthOptions) => ({ $daysInMonth: options } as Expression),
  default: (left: ValueExpr, right: ValueExpr) => ({ $default: [left, right] } as Expression),
} as const;
