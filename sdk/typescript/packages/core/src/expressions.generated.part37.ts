import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type ToZoneOptions = {
  value: ValueExpr;
  zone: ValueExpr;
};

export type TruncOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};

export const operatorCatalogPart37 = [
  {
    "argumentKinds": [],
    "example": {
      "$toZone": {
        "value": "2025-01-01T00:00:00Z",
        "zone": "America/New_York"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "zone"
      }
    ],
    "introducedIn": 5,
    "name": "$toZone",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "zone"
      ]
    },
    "summary": "Formats an RFC 3339 instant with the offset of a pinned IANA time zone."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$trim": [
        "  text  "
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$trim",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Removes Unicode whitespace from both ends of a string."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$trimEnd": [
        "text  "
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$trimEnd",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Removes Unicode whitespace from the end of a string."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$trimStart": [
        "  text"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$trimStart",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Removes Unicode whitespace from the start of a string."
  },
  {
    "argumentKinds": [],
    "example": {
      "$trunc": {
        "scale": 1,
        "value": 1.29
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "scale"
      }
    ],
    "introducedIn": 3,
    "name": "$trunc",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "scale"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Truncates an exact decimal number toward zero at the requested scale."
  }
] as const;

export const exprPart37 = {
  toZone: (options: ToZoneOptions) => ({ $toZone: options } as Expression),
  trim: (value: ValueExpr) => ({ $trim: [value] } as Expression),
  trimEnd: (value: ValueExpr) => ({ $trimEnd: [value] } as Expression),
  trimStart: (value: ValueExpr) => ({ $trimStart: [value] } as Expression),
  trunc: (options: TruncOptions) => ({ $trunc: options } as Expression),
} as const;
