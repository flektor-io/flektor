import type { Expression, ValueExpr } from './expressions.types.generated.js';



export const operatorCatalogPart04 = [
  {
    "argumentKinds": [],
    "example": {
      "$coalesce": [
        null,
        "ready"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$coalesce",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Returns the first value that is neither null nor an empty string."
  },
  {
    "argumentKinds": [],
    "example": {
      "$concat": [
        "order-",
        7
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$concat",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Concatenates the display form of its arguments."
  },
  {
    "argumentKinds": [],
    "example": {
      "$concatArrays": [
        [
          1
        ],
        [
          2,
          3
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$concatArrays",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "variadicArray"
    },
    "summary": "Concatenates bounded arrays in argument order."
  },
  {
    "argumentKinds": [
      "text",
      "text"
    ],
    "example": {
      "$constantTimeEq": [
        "token",
        "token"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$constantTimeEq",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Compares two strings in constant time after checking their lengths."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$contains": [
        "flektor",
        "lek"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$contains",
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
    "summary": "Checks whether the first display value contains the second."
  }
] as const;

export const exprPart04 = {
  coalesce: (...values: ValueExpr[]) => ({ $coalesce: values } as Expression),
  concat: (...values: ValueExpr[]) => ({ $concat: values } as Expression),
  concatArrays: (...values: ValueExpr[]) => ({ $concatArrays: values } as Expression),
  constantTimeEq: (left: ValueExpr, right: ValueExpr) => ({ $constantTimeEq: [left, right] } as Expression),
  contains: (value: ValueExpr, search: ValueExpr) => ({ $contains: [value, search] } as Expression),
} as const;
