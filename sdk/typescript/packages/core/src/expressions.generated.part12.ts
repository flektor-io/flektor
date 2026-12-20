import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type GetOptions = {
  from: ValueExpr;
  path: ValueExpr;
  default?: ValueExpr;
};

export type GroupByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};

export const operatorCatalogPart12 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$gcd": [
        12,
        18
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$gcd",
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
    "summary": "Returns the greatest common divisor of two signed 64-bit integers."
  },
  {
    "argumentKinds": [],
    "example": {
      "$get": {
        "from": {
          "a": 1
        },
        "path": "a"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "from"
      },
      {
        "kind": "text",
        "name": "path"
      },
      {
        "kind": "any",
        "name": "default"
      }
    ],
    "introducedIn": 3,
    "name": "$get",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [
        "default"
      ],
      "required": [
        "from",
        "path"
      ]
    },
    "summary": "Reads a bounded path, returning a default value when it is missing."
  },
  {
    "argumentKinds": [],
    "example": {
      "$groupBy": {
        "by": "@item",
        "from": [
          1,
          1,
          2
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
        "name": "by"
      }
    ],
    "introducedIn": 3,
    "name": "$groupBy",
    "pure": true,
    "resources": {
      "allocation": "bounded key index and result map",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "by"
      ]
    },
    "summary": "Groups items by canonical keys while preserving source order."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$gt": [
        3,
        2
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$gt",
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
    "summary": "Checks whether the first number is greater than the second."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$gte": [
        2,
        2
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$gte",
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
    "summary": "Checks whether the first number is greater than or equal to the second."
  }
] as const;

export const exprPart12 = {
  gcd: (left: ValueExpr, right: ValueExpr) => ({ $gcd: [left, right] } as Expression),
  get: (options: GetOptions) => ({ $get: options } as Expression),
  groupBy: (options: GroupByOptions) => ({ $groupBy: options } as Expression),
  gt: (left: ValueExpr, right: ValueExpr) => ({ $gt: [left, right] } as Expression),
  gte: (left: ValueExpr, right: ValueExpr) => ({ $gte: [left, right] } as Expression),
} as const;
