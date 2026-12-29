import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type LengthOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export const operatorCatalogPart18 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$lcm": [
        4,
        6
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$lcm",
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
    "summary": "Returns the least common multiple of two signed 64-bit integers."
  },
  {
    "argumentKinds": [
      "text",
      "number"
    ],
    "example": {
      "$left": [
        "Flektor",
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$left",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns the first count Unicode scalar values from a string."
  },
  {
    "argumentKinds": [
      "text",
      "number"
    ],
    "example": {
      "$leftBytes": [
        "Flektor",
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$leftBytes",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns a UTF-8 string prefix by byte count at a character boundary."
  },
  {
    "argumentKinds": [],
    "example": {
      "$length": {
        "from": [
          "a",
          "b"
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
        "name": "where"
      },
      {
        "kind": "any",
        "name": "select"
      }
    ],
    "introducedIn": 2,
    "name": "$length",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "aggregate"
    },
    "summary": "Returns the number of source items that satisfy the optional predicate."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$lengthBytes": [
        "é"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$lengthBytes",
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
    "summary": "Returns the UTF-8 byte length of a string."
  }
] as const;

export const exprPart18 = {
  lcm: (left: ValueExpr, right: ValueExpr) => ({ $lcm: [left, right] } as Expression),
  left: (left: ValueExpr, right: ValueExpr) => ({ $left: [left, right] } as Expression),
  leftBytes: (left: ValueExpr, right: ValueExpr) => ({ $leftBytes: [left, right] } as Expression),
  length: (options: LengthOptions) => ({ $length: options } as Expression),
  lengthBytes: (value: ValueExpr) => ({ $lengthBytes: [value] } as Expression),
} as const;
