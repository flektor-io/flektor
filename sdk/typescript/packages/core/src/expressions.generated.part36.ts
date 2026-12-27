import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type TimeTruncateOptions = {
  value: ValueExpr;
  unit: ValueExpr;
  zone?: ValueExpr;
};

export const operatorCatalogPart36 = [
  {
    "argumentKinds": [],
    "example": {
      "$timeTruncate": {
        "unit": "day",
        "value": "2025-01-02T03:04:05Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "unit"
      },
      {
        "kind": "text",
        "name": "zone"
      }
    ],
    "introducedIn": 5,
    "name": "$timeTruncate",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "zone"
      ],
      "required": [
        "value",
        "unit"
      ]
    },
    "summary": "Truncates an RFC 3339 instant to a calendar boundary and returns UTC."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$toDecimal": [
        1.25
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$toDecimal",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns a value using the decimal numeric representation."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$toInt": [
        3.8
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$toInt",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Truncates a numeric value to a signed 64-bit integer."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$toNumber": [
        "3.5"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$toNumber",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Converts a supported value to a floating-point number."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$toString": [
        3
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$toString",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Converts a value to its display string."
  }
] as const;

export const exprPart36 = {
  timeTruncate: (options: TimeTruncateOptions) => ({ $timeTruncate: options } as Expression),
  toDecimal: (value: ValueExpr) => ({ $toDecimal: [value] } as Expression),
  toInt: (value: ValueExpr) => ({ $toInt: [value] } as Expression),
  toNumber: (value: ValueExpr) => ({ $toNumber: [value] } as Expression),
  toString: (value: ValueExpr) => ({ $toString: [value] } as Expression),
} as const;
