import type { Expression, ValueExpr } from './expressions.types.generated.js';



export const operatorCatalogPart02 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$bitAnd": [
        6,
        3
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$bitAnd",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Applies signed 64-bit AND to two integers."
  },
  {
    "argumentKinds": [
      "number"
    ],
    "example": {
      "$bitNot": [
        1
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$bitNot",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Applies signed 64-bit NOT to an integer."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$bitOr": [
        4,
        1
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$bitOr",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Applies signed 64-bit OR to two integers."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$bitXor": [
        7,
        3
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$bitXor",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Applies signed 64-bit XOR to two integers."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$blake3": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$blake3",
    "pure": true,
    "resources": {
      "allocation": "canonical byte buffer and bounded digest result",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the BLAKE3 digest of canonical JSON bytes."
  }
] as const;

export const exprPart02 = {
  bitAnd: (left: ValueExpr, right: ValueExpr) => ({ $bitAnd: [left, right] } as Expression),
  bitNot: (value: ValueExpr) => ({ $bitNot: [value] } as Expression),
  bitOr: (left: ValueExpr, right: ValueExpr) => ({ $bitOr: [left, right] } as Expression),
  bitXor: (left: ValueExpr, right: ValueExpr) => ({ $bitXor: [left, right] } as Expression),
  blake3: (value: ValueExpr) => ({ $blake3: [value] } as Expression),
} as const;
