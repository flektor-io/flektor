import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type MinOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export type MinByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};

export type ModeOptions = {
  from: ValueExpr;
};

export const operatorCatalogPart22 = [
  {
    "argumentKinds": [],
    "example": {
      "$min": {
        "from": [
          2,
          4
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
    "name": "$min",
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
    "summary": "Returns the least selected numeric value."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$min2": [
        2,
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$min2",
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
    "summary": "Returns the lesser of two exact decimal numbers."
  },
  {
    "argumentKinds": [],
    "example": {
      "$minBy": {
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
    "name": "$minBy",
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
    "summary": "Returns the minimum of a projected numeric selection."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$mod": [
        7,
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$mod",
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
    "summary": "Returns the exact decimal remainder with checked overflow."
  },
  {
    "argumentKinds": [],
    "example": {
      "$mode": {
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
      }
    ],
    "introducedIn": 6,
    "name": "$mode",
    "pure": true,
    "resources": {
      "allocation": "bounded numeric scratch vector and one result value",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from"
      ]
    },
    "summary": "Returns the most frequent value, breaking ties by typed JSON order."
  }
] as const;

export const exprPart22 = {
  min: (options: MinOptions) => ({ $min: options } as Expression),
  min2: (left: ValueExpr, right: ValueExpr) => ({ $min2: [left, right] } as Expression),
  minBy: (options: MinByOptions) => ({ $minBy: options } as Expression),
  mod: (left: ValueExpr, right: ValueExpr) => ({ $mod: [left, right] } as Expression),
  mode: (options: ModeOptions) => ({ $mode: options } as Expression),
} as const;
