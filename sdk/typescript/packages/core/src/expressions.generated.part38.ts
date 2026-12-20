import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type TruncateOptions = {
  value: ValueExpr;
  length: ValueExpr;
  suffix?: ValueExpr;
};

export type UniqueByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};

export const operatorCatalogPart38 = [
  {
    "argumentKinds": [],
    "example": {
      "$truncate": {
        "length": 4,
        "value": "flektor"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "length"
      },
      {
        "kind": "text",
        "name": "suffix"
      }
    ],
    "introducedIn": 6,
    "name": "$truncate",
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
        "suffix"
      ],
      "required": [
        "value",
        "length"
      ]
    },
    "summary": "Truncates text to a Unicode-scalar length and appends a bounded suffix."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$typeOf": [
        null
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$typeOf",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the JSON type name of a value."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$unflatten": [
        {
          "/a/b": 1
        }
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$unflatten",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "unary"
    },
    "summary": "Builds nested objects from escaped JSON Pointer paths."
  },
  {
    "argumentKinds": [
      "collection",
      "collection"
    ],
    "example": {
      "$union": [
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
    "name": "$union",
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
    "summary": "Combines arrays while keeping first canonically unique occurrences."
  },
  {
    "argumentKinds": [],
    "example": {
      "$uniqueBy": {
        "by": "@item",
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
      },
      {
        "kind": "any",
        "name": "by"
      }
    ],
    "introducedIn": 6,
    "name": "$uniqueBy",
    "pure": true,
    "resources": {
      "allocation": "canonical-value index and bounded result array",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "by"
      ]
    },
    "summary": "Keeps the first item for each canonically unique projected key."
  }
] as const;

export const exprPart38 = {
  truncate: (options: TruncateOptions) => ({ $truncate: options } as Expression),
  typeOf: (value: ValueExpr) => ({ $typeOf: [value] } as Expression),
  unflatten: (value: ValueExpr) => ({ $unflatten: [value] } as Expression),
  union: (left: ValueExpr, right: ValueExpr) => ({ $union: [left, right] } as Expression),
  uniqueBy: (options: UniqueByOptions) => ({ $uniqueBy: options } as Expression),
} as const;
