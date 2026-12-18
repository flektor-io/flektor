import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type DistinctOptions = {
  from: ValueExpr;
};

export type DivOptions = {
  left: ValueExpr;
  right: ValueExpr;
  precision?: ValueExpr;
  mode?: ValueExpr;
};

export type DropOptions = {
  from: ValueExpr;
  count: ValueExpr;
};

export const operatorCatalogPart08 = [
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$diff": [
        {
          "a": 1
        },
        {
          "a": 2
        }
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$diff",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns a bounded JSON Patch-shaped diff between two values."
  },
  {
    "argumentKinds": [
      "collection",
      "collection"
    ],
    "example": {
      "$difference": [
        [
          1,
          2
        ],
        [
          2
        ]
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$difference",
    "pure": true,
    "resources": {
      "allocation": "canonical-value index and bounded result array",
      "complexity": "expected O(n + m); canonical-value index",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Keeps first-side values that do not occur canonically on the second side."
  },
  {
    "argumentKinds": [],
    "example": {
      "$distinct": {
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
    "introducedIn": 2,
    "name": "$distinct",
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
        "from"
      ]
    },
    "summary": "Keeps the first occurrence of each canonically equal item."
  },
  {
    "argumentKinds": [],
    "example": {
      "$div": {
        "left": 1,
        "mode": "HALF_EVEN",
        "precision": 6,
        "right": 3
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "left"
      },
      {
        "kind": "number",
        "name": "right"
      },
      {
        "kind": "number",
        "name": "precision"
      },
      {
        "kind": "text",
        "name": "mode"
      }
    ],
    "introducedIn": 3,
    "name": "$div",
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
        "precision",
        "mode"
      ],
      "required": [
        "left",
        "right"
      ]
    },
    "summary": "Divides exact decimal numbers using bounded precision and explicit rounding."
  },
  {
    "argumentKinds": [],
    "example": {
      "$drop": {
        "count": 1,
        "from": [
          1,
          2,
          3
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 3,
    "name": "$drop",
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
        "count"
      ]
    },
    "summary": "Returns the source array after dropping a bounded number of leading items."
  }
] as const;

export const exprPart08 = {
  diff: (left: ValueExpr, right: ValueExpr) => ({ $diff: [left, right] } as Expression),
  difference: (left: ValueExpr, right: ValueExpr) => ({ $difference: [left, right] } as Expression),
  distinct: (options: DistinctOptions) => ({ $distinct: options } as Expression),
  div: (options: DivOptions) => ({ $div: options } as Expression),
  drop: (options: DropOptions) => ({ $drop: options } as Expression),
} as const;
