import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type NormalizeOptions = {
  value: ValueExpr;
  form?: ValueExpr;
};

export const operatorCatalogPart23 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$mul": [
        2,
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$mul",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Multiplies exact decimal numbers with checked overflow."
  },
  {
    "argumentKinds": [
      "number"
    ],
    "example": {
      "$neg": [
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$neg",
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
    "summary": "Negates an exact decimal number with checked overflow."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$neq": [
        1,
        2
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$neq",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Checks whether two values are not canonically equal."
  },
  {
    "argumentKinds": [],
    "example": {
      "$normalize": {
        "form": "NFC",
        "value": "é"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "form"
      }
    ],
    "introducedIn": 6,
    "name": "$normalize",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "form"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Normalizes text using NFC or NFKC with pinned Unicode tables."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$not": [
        false
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$not",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the negation of a value's truthiness."
  }
] as const;

export const exprPart23 = {
  mul: (left: ValueExpr, right: ValueExpr) => ({ $mul: [left, right] } as Expression),
  neg: (value: ValueExpr) => ({ $neg: [value] } as Expression),
  neq: (left: ValueExpr, right: ValueExpr) => ({ $neq: [left, right] } as Expression),
  normalize: (options: NormalizeOptions) => ({ $normalize: options } as Expression),
  not: (value: ValueExpr) => ({ $not: [value] } as Expression),
} as const;
