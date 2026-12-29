import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type IsLeapYearOptions = {
  value: ValueExpr;
};

export const operatorCatalogPart15 = [
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isArray": [
        []
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isArray",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is a JSON array."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isBool": [
        true
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isBool",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is a JSON boolean."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isEmpty": [
        []
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isEmpty",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a string, array, or object has no entries."
  },
  {
    "argumentKinds": [],
    "example": {
      "$isLeapYear": {
        "value": "2024-01-01"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$isLeapYear",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value"
      ]
    },
    "summary": "Returns whether the input calendar year is a leap year."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isNull": [
        null
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isNull",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is JSON null."
  }
] as const;

export const exprPart15 = {
  isArray: (value: ValueExpr) => ({ $isArray: [value] } as Expression),
  isBool: (value: ValueExpr) => ({ $isBool: [value] } as Expression),
  isEmpty: (value: ValueExpr) => ({ $isEmpty: [value] } as Expression),
  isLeapYear: (options: IsLeapYearOptions) => ({ $isLeapYear: options } as Expression),
  isNull: (value: ValueExpr) => ({ $isNull: [value] } as Expression),
} as const;
