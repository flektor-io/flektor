import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type VarianceOptions = {
  from: ValueExpr;
};

export const operatorCatalogPart40 = [
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$urlEncodePath": [
        "a b/c"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$urlEncodePath",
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
    "summary": "Encodes path text as RFC 3986 while preserving slash separators."
  },
  {
    "argumentKinds": [],
    "example": {
      "$uuid": []
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$uuid",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "arity": 0,
      "kind": "fixedArray"
    },
    "summary": "Returns a stable UUID derived from execution, node, and activation identity."
  },
  {
    "argumentKinds": [
      "text",
      "text"
    ],
    "example": {
      "$uuidV5": [
        "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
        "flektor"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$uuidV5",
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
    "summary": "Returns the UUID version 5 for a namespace UUID and name."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$values": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$values",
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
    "summary": "Returns object values in canonical key order."
  },
  {
    "argumentKinds": [],
    "example": {
      "$variance": {
        "from": [
          1,
          3
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      }
    ],
    "introducedIn": 6,
    "name": "$variance",
    "pure": true,
    "resources": {
      "allocation": "bounded numeric scratch vector and one result value",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from"
      ]
    },
    "summary": "Returns population variance rounded to 18 decimal places."
  }
] as const;

export const exprPart40 = {
  urlEncodePath: (value: ValueExpr) => ({ $urlEncodePath: [value] } as Expression),
  uuid: () => ({ $uuid: [] } as Expression),
  uuidV5: (left: ValueExpr, right: ValueExpr) => ({ $uuidV5: [left, right] } as Expression),
  values: (value: ValueExpr) => ({ $values: [value] } as Expression),
  variance: (options: VarianceOptions) => ({ $variance: options } as Expression),
} as const;
