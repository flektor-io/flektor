import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type KeyByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};

export const operatorCatalogPart17 = [
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$jsonParse": [
        "{\"ok\":true}"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$jsonParse",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "unary"
    },
    "summary": "Parses bounded JSON text into a JSON value."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$jsonStringify": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$jsonStringify",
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
    "summary": "Serializes a value as bounded canonical JSON text."
  },
  {
    "argumentKinds": [],
    "example": {
      "$keyBy": {
        "by": "@item",
        "from": [
          1,
          2
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "by"
      }
    ],
    "introducedIn": 3,
    "name": "$keyBy",
    "pure": true,
    "resources": {
      "allocation": "bounded key index and result map",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "by"
      ]
    },
    "summary": "Indexes items by canonical keys, keeping the last value for duplicate keys."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$keys": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$keys",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns object keys in canonical order."
  },
  {
    "argumentKinds": [
      "collection"
    ],
    "example": {
      "$last": [
        [
          1,
          2
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$last",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the last array item, or null for an empty array."
  }
] as const;

export const exprPart17 = {
  jsonParse: (value: ValueExpr) => ({ $jsonParse: [value] } as Expression),
  jsonStringify: (value: ValueExpr) => ({ $jsonStringify: [value] } as Expression),
  keyBy: (options: KeyByOptions) => ({ $keyBy: options } as Expression),
  keys: (value: ValueExpr) => ({ $keys: [value] } as Expression),
  last: (value: ValueExpr) => ({ $last: [value] } as Expression),
} as const;
