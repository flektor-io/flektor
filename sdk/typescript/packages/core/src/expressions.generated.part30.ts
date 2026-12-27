import type { Expression, ValueExpr } from './expressions.types.generated.js';



export const operatorCatalogPart30 = [
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$sha3_256": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$sha3_256",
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
    "summary": "Returns the SHA3-256 digest of canonical JSON bytes."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$sha512": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$sha512",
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
    "summary": "Returns the SHA-512 digest of canonical JSON bytes."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$shiftLeft": [
        2,
        3
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$shiftLeft",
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
    "summary": "Shifts a signed 64-bit integer left by 0 through 63 bits."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$shiftRight": [
        16,
        2
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$shiftRight",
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
    "summary": "Arithmetic-shifts a signed 64-bit integer right by 0 through 63 bits."
  },
  {
    "argumentKinds": [
      "number"
    ],
    "example": {
      "$sign": [
        -4
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$sign",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns -1, 0, or 1 according to the sign of a number."
  }
] as const;

export const exprPart30 = {
  sha3_256: (value: ValueExpr) => ({ $sha3_256: [value] } as Expression),
  sha512: (value: ValueExpr) => ({ $sha512: [value] } as Expression),
  shiftLeft: (left: ValueExpr, right: ValueExpr) => ({ $shiftLeft: [left, right] } as Expression),
  shiftRight: (left: ValueExpr, right: ValueExpr) => ({ $shiftRight: [left, right] } as Expression),
  sign: (value: ValueExpr) => ({ $sign: [value] } as Expression),
} as const;
