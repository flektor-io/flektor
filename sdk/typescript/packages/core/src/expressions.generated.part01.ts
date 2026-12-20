import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type AvgOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export type AvgByOptions = {
  from: ValueExpr;
  select: ValueExpr;
  where?: ValueExpr;
};

export type Base64DecodeOptions = {
  value: ValueExpr;
  variant?: ValueExpr;
  padding?: ValueExpr;
};

export type Base64EncodeOptions = {
  value: ValueExpr;
  variant?: ValueExpr;
  padding?: ValueExpr;
};

export const operatorCatalogPart01 = [
  {
    "argumentKinds": [],
    "example": {
      "$avg": {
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
    "name": "$avg",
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
    "summary": "Returns the arithmetic mean of selected numeric values."
  },
  {
    "argumentKinds": [],
    "example": {
      "$avgBy": {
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
    "name": "$avgBy",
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
    "summary": "Returns the exact average of a projected numeric selection."
  },
  {
    "argumentKinds": [],
    "example": {
      "$base64Decode": {
        "value": "SGk="
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "variant"
      },
      {
        "kind": "boolean",
        "name": "padding"
      }
    ],
    "introducedIn": 3,
    "name": "$base64Decode",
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
        "variant",
        "padding"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Decodes standard or URL-safe base64 into a bounded byte array."
  },
  {
    "argumentKinds": [],
    "example": {
      "$base64Encode": {
        "value": "Hi"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "variant"
      },
      {
        "kind": "boolean",
        "name": "padding"
      }
    ],
    "introducedIn": 3,
    "name": "$base64Encode",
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
        "variant",
        "padding"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Encodes UTF-8 text or a byte array as standard or URL-safe base64."
  },
  {
    "argumentKinds": [
      "any",
      "any",
      "any"
    ],
    "example": {
      "$between": [
        2,
        1,
        3
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$between",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 3,
      "kind": "fixedArray"
    },
    "summary": "Checks whether a value is between two typed-order bounds, inclusive."
  }
] as const;

export const exprPart01 = {
  avg: (options: AvgOptions) => ({ $avg: options } as Expression),
  avgBy: (options: AvgByOptions) => ({ $avgBy: options } as Expression),
  base64Decode: (options: Base64DecodeOptions) => ({ $base64Decode: options } as Expression),
  base64Encode: (options: Base64EncodeOptions) => ({ $base64Encode: options } as Expression),
  between: (left: ValueExpr, right: ValueExpr, third: ValueExpr) => ({ $between: [left, right, third] } as Expression),
} as const;
