import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type CallOptions = {
  fn: ValueExpr;
  args: ValueExpr;
};

export type CeilOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};

export type ChunkOptions = {
  from: ValueExpr;
  size: ValueExpr;
};

export const operatorCatalogPart03 = [
  {
    "argumentKinds": [],
    "example": {
      "$call": {
        "args": [
          2
        ],
        "fn": "app.double"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "fn"
      },
      {
        "kind": "collection",
        "name": "args"
      }
    ],
    "introducedIn": 7,
    "name": "$call",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "fn",
        "args"
      ]
    },
    "summary": "Calls a declared, versioned application function with evaluated positional arguments."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$capitalize": [
        "flektor"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$capitalize",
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
    "summary": "Uppercases the first Unicode scalar and lowercases the rest."
  },
  {
    "argumentKinds": [],
    "example": {
      "$ceil": {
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
      }
    ],
    "introducedIn": 3,
    "name": "$ceil",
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
    "summary": "Rounds a number toward positive infinity at a decimal scale."
  },
  {
    "argumentKinds": [],
    "example": {
      "$chunk": {
        "from": [
          1,
          2,
          3
        ],
        "size": 2
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "number",
        "name": "size"
      }
    ],
    "introducedIn": 6,
    "name": "$chunk",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "size"
      ]
    },
    "summary": "Splits an array into bounded chunks with a final partial chunk when needed."
  },
  {
    "argumentKinds": [
      "number",
      "number",
      "number"
    ],
    "example": {
      "$clamp": [
        5,
        0,
        4
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$clamp",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "arity": 3,
      "kind": "fixedArray"
    },
    "summary": "Clamps a number to inclusive lower and upper bounds."
  }
] as const;

export const exprPart03 = {
  call: (options: CallOptions) => ({ $call: options } as Expression),
  capitalize: (value: ValueExpr) => ({ $capitalize: [value] } as Expression),
  ceil: (options: CeilOptions) => ({ $ceil: options } as Expression),
  chunk: (options: ChunkOptions) => ({ $chunk: options } as Expression),
  clamp: (left: ValueExpr, right: ValueExpr, third: ValueExpr) => ({ $clamp: [left, right, third] } as Expression),
} as const;
