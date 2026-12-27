import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type MapOptions = {
  from: ValueExpr;
  to: ValueExpr;
};

export const operatorCatalogPart19 = [
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$lengthGraphemes": [
        "flektor"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$lengthGraphemes",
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
    "summary": "Returns the Unicode grapheme-cluster count of a string."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$lower": [
        "FLEKTOR"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$lower",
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
    "summary": "Converts a value's display form to lowercase."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$lt": [
        1,
        2
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$lt",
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
    "summary": "Checks whether the first number is less than the second."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$lte": [
        2,
        2
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$lte",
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
    "summary": "Checks whether the first number is less than or equal to the second."
  },
  {
    "argumentKinds": [],
    "example": {
      "$map": {
        "from": [
          1,
          2
        ],
        "to": {
          "$concat": [
            "@item",
            "!"
          ]
        }
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "to"
      }
    ],
    "introducedIn": 2,
    "name": "$map",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "to"
      ]
    },
    "summary": "Transforms each source item using the expression in the item scope."
  }
] as const;

export const exprPart19 = {
  lengthGraphemes: (value: ValueExpr) => ({ $lengthGraphemes: [value] } as Expression),
  lower: (value: ValueExpr) => ({ $lower: [value] } as Expression),
  lt: (left: ValueExpr, right: ValueExpr) => ({ $lt: [left, right] } as Expression),
  lte: (left: ValueExpr, right: ValueExpr) => ({ $lte: [left, right] } as Expression),
  map: (options: MapOptions) => ({ $map: options } as Expression),
} as const;
