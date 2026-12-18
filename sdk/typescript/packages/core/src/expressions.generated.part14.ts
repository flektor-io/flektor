import type { Expression, ValueExpr } from './expressions.types.generated.js';



export const operatorCatalogPart14 = [
  {
    "argumentKinds": [
      "any",
      "any",
      "any"
    ],
    "example": {
      "$if": [
        true,
        "yes",
        "no"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$if",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "arity": 3,
      "kind": "fixedArray"
    },
    "summary": "Evaluates and returns the selected conditional branch."
  },
  {
    "argumentKinds": [
      "any",
      "collection"
    ],
    "example": {
      "$in": [
        2,
        [
          1,
          2,
          3
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$in",
    "pure": true,
    "resources": {
      "allocation": "literal plan: bounded hash index; dynamic input: scan",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Checks canonical membership in an array."
  },
  {
    "argumentKinds": [
      "collection",
      "any"
    ],
    "example": {
      "$includes": [
        [
          1,
          2
        ],
        2
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$includes",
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
    "summary": "Checks whether an array contains a canonically equal value."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$indexOf": [
        "flektor",
        "k"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$indexOf",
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
    "summary": "Returns the first Unicode character or canonical array index, or -1."
  },
  {
    "argumentKinds": [
      "collection",
      "collection"
    ],
    "example": {
      "$intersect": [
        [
          1,
          2
        ],
        [
          2,
          3
        ]
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$intersect",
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
    "summary": "Keeps first-side values that occur canonically on the second side."
  }
] as const;

export const exprPart14 = {
  if: (condition: ValueExpr, whenTrue: ValueExpr, whenFalse: ValueExpr) => ({ $if: [condition, whenTrue, whenFalse] } as Expression),
  in: (left: ValueExpr, right: ValueExpr) => ({ $in: [left, right] } as Expression),
  includes: (left: ValueExpr, right: ValueExpr) => ({ $includes: [left, right] } as Expression),
  indexOf: (left: ValueExpr, right: ValueExpr) => ({ $indexOf: [left, right] } as Expression),
  intersect: (left: ValueExpr, right: ValueExpr) => ({ $intersect: [left, right] } as Expression),
} as const;
