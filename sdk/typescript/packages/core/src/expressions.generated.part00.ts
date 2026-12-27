import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type AddBusinessDaysOptions = {
  value: ValueExpr;
  days: ValueExpr;
  holidays?: ValueExpr;
};

export const operatorCatalogPart00 = [
  {
    "argumentKinds": [
      "number"
    ],
    "example": {
      "$abs": [
        -3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$abs",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the absolute value of a number with checked overflow."
  },
  {
    "argumentKinds": [
      "number",
      "number"
    ],
    "example": {
      "$add": [
        1,
        2
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$add",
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
    "summary": "Adds two exact decimal numbers with checked overflow."
  },
  {
    "argumentKinds": [],
    "example": {
      "$addBusinessDays": {
        "days": 1,
        "value": "2025-01-03"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "days"
      },
      {
        "kind": "collection",
        "name": "holidays"
      }
    ],
    "introducedIn": 5,
    "name": "$addBusinessDays",
    "pure": true,
    "resources": {
      "allocation": "bounded holiday vector and one result value",
      "complexity": "O(h log h + log d log h); holidays ≤ 10,000",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "holidays"
      ],
      "required": [
        "value",
        "days"
      ]
    },
    "summary": "Adds business days, excluding weekends and an optional bounded holiday list."
  },
  {
    "argumentKinds": [],
    "example": {
      "$all": [
        true,
        1
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$all",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Returns true when every value is truthy."
  },
  {
    "argumentKinds": [],
    "example": {
      "$any": [
        false,
        1
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$any",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Returns true when at least one value is truthy."
  }
] as const;

export const exprPart00 = {
  abs: (value: ValueExpr) => ({ $abs: [value] } as Expression),
  add: (left: ValueExpr, right: ValueExpr) => ({ $add: [left, right] } as Expression),
  addBusinessDays: (options: AddBusinessDaysOptions) => ({ $addBusinessDays: options } as Expression),
  all: (...values: ValueExpr[]) => ({ $all: values } as Expression),
  any: (...values: ValueExpr[]) => ({ $any: values } as Expression),
} as const;
