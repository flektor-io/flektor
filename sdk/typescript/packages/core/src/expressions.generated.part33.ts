import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type SubstringOptions = {
  value: ValueExpr;
  start: ValueExpr;
  count?: ValueExpr;
};

export type SubstringBytesOptions = {
  value: ValueExpr;
  start: ValueExpr;
  count?: ValueExpr;
};

export type SumOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export type SumByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};

export const operatorCatalogPart33 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$sub": [
        3,
        1
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$sub",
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
    "summary": "Subtracts exact decimal numbers with checked overflow."
  },
  {
    "argumentKinds": [],
    "example": {
      "$substring": {
        "count": 3,
        "start": 1,
        "value": "Flektor"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "start"
      },
      {
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 3,
    "name": "$substring",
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
        "count"
      ],
      "required": [
        "value",
        "start"
      ]
    },
    "summary": "Returns a bounded substring by Unicode scalar indices."
  },
  {
    "argumentKinds": [],
    "example": {
      "$substringBytes": {
        "count": 3,
        "start": 1,
        "value": "Flektor"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "start"
      },
      {
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 3,
    "name": "$substringBytes",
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
        "count"
      ],
      "required": [
        "value",
        "start"
      ]
    },
    "summary": "Returns a UTF-8 substring by byte indices at character boundaries."
  },
  {
    "argumentKinds": [],
    "example": {
      "$sum": {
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
    "name": "$sum",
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
    "summary": "Sums selected numeric values."
  },
  {
    "argumentKinds": [],
    "example": {
      "$sumBy": {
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
    "name": "$sumBy",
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
    "summary": "Returns the exact sum of a projected numeric selection."
  }
] as const;

export const exprPart33 = {
  sub: (left: ValueExpr, right: ValueExpr) => ({ $sub: [left, right] } as Expression),
  substring: (options: SubstringOptions) => ({ $substring: options } as Expression),
  substringBytes: (options: SubstringBytesOptions) => ({ $substringBytes: options } as Expression),
  sum: (options: SumOptions) => ({ $sum: options } as Expression),
  sumBy: (options: SumByOptions) => ({ $sumBy: options } as Expression),
} as const;
