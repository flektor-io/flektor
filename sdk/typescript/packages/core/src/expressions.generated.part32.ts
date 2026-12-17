import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type SplitOptions = {
  value: ValueExpr;
  separator: ValueExpr;
  limit?: ValueExpr;
};

export type StartOfMonthOptions = {
  value: ValueExpr;
};

export type StddevOptions = {
  from: ValueExpr;
};

export const operatorCatalogPart32 = [
  {
    "argumentKinds": [],
    "example": {
      "$split": {
        "separator": ",",
        "value": "a,b"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "separator"
      },
      {
        "kind": "number",
        "name": "limit"
      }
    ],
    "introducedIn": 3,
    "name": "$split",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [
        "limit"
      ],
      "required": [
        "value",
        "separator"
      ]
    },
    "summary": "Splits text on a literal separator into a bounded array."
  },
  {
    "argumentKinds": [
      "number"
    ],
    "example": {
      "$sqrt": [
        4
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$sqrt",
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
    "summary": "Returns a non-negative square root rounded to 18 decimal places."
  },
  {
    "argumentKinds": [],
    "example": {
      "$startOfMonth": {
        "value": "2024-02-18"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$startOfMonth",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value"
      ]
    },
    "summary": "Returns the first calendar day of the input month as YYYY-MM-DD."
  },
  {
    "argumentKinds": [
      "text",
      "text"
    ],
    "example": {
      "$startsWith": [
        "flektor",
        "fle"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$startsWith",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Checks whether a string starts with a prefix."
  },
  {
    "argumentKinds": [],
    "example": {
      "$stddev": {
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
    "name": "$stddev",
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
    "summary": "Returns population standard deviation rounded to 18 decimal places."
  }
] as const;

export const exprPart32 = {
  split: (options: SplitOptions) => ({ $split: options } as Expression),
  sqrt: (value: ValueExpr) => ({ $sqrt: [value] } as Expression),
  startOfMonth: (options: StartOfMonthOptions) => ({ $startOfMonth: options } as Expression),
  startsWith: (left: ValueExpr, right: ValueExpr) => ({ $startsWith: [left, right] } as Expression),
  stddev: (options: StddevOptions) => ({ $stddev: options } as Expression),
} as const;
