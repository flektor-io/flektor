import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type RoundOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
  mode?: ValueExpr;
};

export type SetOptions = {
  from: ValueExpr;
  path: ValueExpr;
  value: ValueExpr;
};

export const operatorCatalogPart29 = [
  {
    "argumentKinds": [
      "text",
      "number"
    ],
    "example": {
      "$right": [
        "Flektor",
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$right",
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
    "summary": "Returns the last count Unicode scalar values from a string."
  },
  {
    "argumentKinds": [
      "text",
      "number"
    ],
    "example": {
      "$rightBytes": [
        "Flektor",
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$rightBytes",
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
    "summary": "Returns a UTF-8 string suffix by byte count at a character boundary."
  },
  {
    "argumentKinds": [],
    "example": {
      "$round": {
        "mode": "HALF_EVEN",
        "scale": 1,
        "value": 1.25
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
      },
      {
        "kind": "text",
        "name": "mode"
      }
    ],
    "introducedIn": 3,
    "name": "$round",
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
        "scale",
        "mode"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Rounds an exact decimal number at the requested scale and mode."
  },
  {
    "argumentKinds": [],
    "example": {
      "$set": {
        "from": {
          "a": 1
        },
        "path": "b",
        "value": 2
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "text",
        "name": "path"
      },
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 6,
    "name": "$set",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "path",
        "value"
      ]
    },
    "summary": "Returns an immutable object with one bounded path replaced or created."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$sha256": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$sha256",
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
    "summary": "Returns the SHA-256 digest of a canonical JSON value."
  }
] as const;

export const exprPart29 = {
  right: (left: ValueExpr, right: ValueExpr) => ({ $right: [left, right] } as Expression),
  rightBytes: (left: ValueExpr, right: ValueExpr) => ({ $rightBytes: [left, right] } as Expression),
  round: (options: RoundOptions) => ({ $round: options } as Expression),
  set: (options: SetOptions) => ({ $set: options } as Expression),
  sha256: (value: ValueExpr) => ({ $sha256: [value] } as Expression),
} as const;
