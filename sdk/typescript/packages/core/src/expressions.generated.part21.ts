import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type MaxByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};

export type MedianOptions = {
  from: ValueExpr;
};

export const operatorCatalogPart21 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$max2": [
        2,
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$max2",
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
    "summary": "Returns the greater of two exact decimal numbers."
  },
  {
    "argumentKinds": [],
    "example": {
      "$maxBy": {
        "from": [
          2,
          4
        ],
        "select": "@item"
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "select"
      },
      {
        "kind": "any",
        "name": "where"
      }
    ],
    "introducedIn": 6,
    "name": "$maxBy",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "where"
      ],
      "required": [
        "from",
        "select"
      ]
    },
    "summary": "Returns the maximum of a projected numeric selection."
  },
  {
    "argumentKinds": [],
    "example": {
      "$median": {
        "from": [
          1,
          3,
          2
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
    "name": "$median",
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
    "summary": "Returns the median of numeric values using exact decimal ordering."
  },
  {
    "argumentKinds": [],
    "example": {
      "$merge": [
        {
          "a": 1
        },
        {
          "b": 2
        }
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$merge",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Merges object arguments from left to right."
  },
  {
    "argumentKinds": [],
    "example": {
      "$mergeDeep": [
        {
          "a": {
            "b": 1
          }
        },
        {
          "a": {
            "c": 2
          }
        }
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$mergeDeep",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Recursively merges bounded objects, replacing arrays and scalar values."
  }
] as const;

export const exprPart21 = {
  max2: (left: ValueExpr, right: ValueExpr) => ({ $max2: [left, right] } as Expression),
  maxBy: (options: MaxByOptions) => ({ $maxBy: options } as Expression),
  median: (options: MedianOptions) => ({ $median: options } as Expression),
  merge: (...values: ValueExpr[]) => ({ $merge: values } as Expression),
  mergeDeep: (...values: ValueExpr[]) => ({ $mergeDeep: values } as Expression),
} as const;
