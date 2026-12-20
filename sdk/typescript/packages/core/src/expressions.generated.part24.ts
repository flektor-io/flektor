import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type OmitOptions = {
  from: ValueExpr;
  keys: ValueExpr;
};

export type PadEndOptions = {
  value: ValueExpr;
  length: ValueExpr;
  with?: ValueExpr;
};

export type PadStartOptions = {
  value: ValueExpr;
  length: ValueExpr;
  with?: ValueExpr;
};

export const operatorCatalogPart24 = [
  {
    "argumentKinds": [],
    "example": {
      "$now": []
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$now",
    "pure": false,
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
    "summary": "Returns the durable transition timestamp."
  },
  {
    "argumentKinds": [
      "collection",
      "number"
    ],
    "example": {
      "$nth": [
        [
          1,
          2
        ],
        1
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$nth",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns the item at a zero-based array index, or null when absent."
  },
  {
    "argumentKinds": [],
    "example": {
      "$omit": {
        "from": {
          "a": 1,
          "b": 2
        },
        "keys": [
          "b"
        ]
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "collection",
        "name": "keys"
      }
    ],
    "introducedIn": 6,
    "name": "$omit",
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
        "keys"
      ]
    },
    "summary": "Returns an object without the listed top-level keys."
  },
  {
    "argumentKinds": [],
    "example": {
      "$padEnd": {
        "length": 3,
        "value": "a",
        "with": "0"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "length"
      },
      {
        "kind": "text",
        "name": "with"
      }
    ],
    "introducedIn": 6,
    "name": "$padEnd",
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
        "with"
      ],
      "required": [
        "value",
        "length"
      ]
    },
    "summary": "Pads text at the end to a Unicode-scalar length."
  },
  {
    "argumentKinds": [],
    "example": {
      "$padStart": {
        "length": 3,
        "value": "a",
        "with": "0"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "length"
      },
      {
        "kind": "text",
        "name": "with"
      }
    ],
    "introducedIn": 6,
    "name": "$padStart",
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
        "with"
      ],
      "required": [
        "value",
        "length"
      ]
    },
    "summary": "Pads text at the start to a Unicode-scalar length."
  }
] as const;

export const exprPart24 = {
  now: () => ({ $now: [] } as Expression),
  nth: (left: ValueExpr, right: ValueExpr) => ({ $nth: [left, right] } as Expression),
  omit: (options: OmitOptions) => ({ $omit: options } as Expression),
  padEnd: (options: PadEndOptions) => ({ $padEnd: options } as Expression),
  padStart: (options: PadStartOptions) => ({ $padStart: options } as Expression),
} as const;
