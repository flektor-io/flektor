import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type RangeOptions = {
  start: ValueExpr;
  end: ValueExpr;
  step?: ValueExpr;
};

export type RatioOptions = {
  value: ValueExpr;
  total: ValueExpr;
};

export const operatorCatalogPart26 = [
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$pow": [
        2,
        3
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$pow",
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
    "summary": "Raises an exact decimal number to a bounded integer exponent."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$queryBuild": [
        {
          "q": "a b"
        }
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$queryBuild",
    "pure": true,
    "resources": {
      "allocation": "bounded parser or formatter buffer and result value",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Builds a URL query string with keys in canonical order."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$queryParse": [
        "q=a%20b"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$queryParse",
    "pure": true,
    "resources": {
      "allocation": "bounded parser or formatter buffer and result value",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "unary"
    },
    "summary": "Parses a query string and groups duplicate keys into arrays."
  },
  {
    "argumentKinds": [],
    "example": {
      "$range": {
        "end": 4,
        "start": 1
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "start"
      },
      {
        "kind": "number",
        "name": "end"
      },
      {
        "kind": "number",
        "name": "step"
      }
    ],
    "introducedIn": 6,
    "name": "$range",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [
        "step"
      ],
      "required": [
        "start",
        "end"
      ]
    },
    "summary": "Builds a bounded half-open numeric range with a nonzero step."
  },
  {
    "argumentKinds": [],
    "example": {
      "$ratio": {
        "total": 4,
        "value": 1
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "total"
      }
    ],
    "introducedIn": 6,
    "name": "$ratio",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "total"
      ]
    },
    "summary": "Returns value divided by total rounded to 18 places."
  }
] as const;

export const exprPart26 = {
  pow: (left: ValueExpr, right: ValueExpr) => ({ $pow: [left, right] } as Expression),
  queryBuild: (value: ValueExpr) => ({ $queryBuild: [value] } as Expression),
  queryParse: (value: ValueExpr) => ({ $queryParse: [value] } as Expression),
  range: (options: RangeOptions) => ({ $range: options } as Expression),
  ratio: (options: RatioOptions) => ({ $ratio: options } as Expression),
} as const;
