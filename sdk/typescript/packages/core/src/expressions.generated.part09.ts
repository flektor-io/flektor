import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type EndOfMonthOptions = {
  value: ValueExpr;
};

export type EpochToTimeOptions = {
  value: ValueExpr;
  unit?: ValueExpr;
};

export const operatorCatalogPart09 = [
  {
    "argumentKinds": [],
    "example": {
      "$endOfMonth": {
        "value": "2024-02-01"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$endOfMonth",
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
    "summary": "Returns the final calendar day of the input month as YYYY-MM-DD."
  },
  {
    "argumentKinds": [
      "text",
      "text"
    ],
    "example": {
      "$endsWith": [
        "flektor",
        "tor"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$endsWith",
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
    "summary": "Checks whether a string ends with a suffix."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$entries": [
        {
          "a": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$entries",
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
    "summary": "Returns object entries as key-value pairs in canonical key order."
  },
  {
    "argumentKinds": [],
    "example": {
      "$epochToTime": {
        "value": 0
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "unit"
      }
    ],
    "introducedIn": 5,
    "name": "$epochToTime",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "unit"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Converts checked Unix seconds or milliseconds to a UTC RFC 3339 instant."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$eq": [
        1,
        1
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$eq",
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
    "summary": "Compares two values using canonical JSON equality."
  }
] as const;

export const exprPart09 = {
  endOfMonth: (options: EndOfMonthOptions) => ({ $endOfMonth: options } as Expression),
  endsWith: (left: ValueExpr, right: ValueExpr) => ({ $endsWith: [left, right] } as Expression),
  entries: (value: ValueExpr) => ({ $entries: [value] } as Expression),
  epochToTime: (options: EpochToTimeOptions) => ({ $epochToTime: options } as Expression),
  eq: (left: ValueExpr, right: ValueExpr) => ({ $eq: [left, right] } as Expression),
} as const;
