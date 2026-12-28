import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type FlattenOptions = {
  from: ValueExpr;
  depth?: ValueExpr;
};

export type FloorOptions = {
  value: ValueExpr;
  scale?: ValueExpr;
};

export type FormatNumberOptions = {
  value: ValueExpr;
  decimals?: ValueExpr;
  decimalSeparator?: ValueExpr;
  groupSeparator?: ValueExpr;
  grouping?: ValueExpr;
  rounding?: ValueExpr;
};

export const operatorCatalogPart11 = [
  {
    "argumentKinds": [],
    "example": {
      "$flatten": {
        "from": [
          [
            1
          ],
          [
            2
          ]
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "number",
        "name": "depth"
      }
    ],
    "introducedIn": 3,
    "name": "$flatten",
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
        "depth"
      ],
      "required": [
        "from"
      ]
    },
    "summary": "Flattens nested arrays to a bounded depth."
  },
  {
    "argumentKinds": [
      "object"
    ],
    "example": {
      "$flattenObject": [
        {
          "a": {
            "b": 1
          }
        }
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$flattenObject",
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
    "summary": "Flattens nested objects into escaped JSON Pointer paths."
  },
  {
    "argumentKinds": [],
    "example": {
      "$floor": {
        "scale": 1,
        "value": 1.25
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "scale"
      }
    ],
    "introducedIn": 3,
    "name": "$floor",
    "pure": true,
    "resources": {
      "allocation": "one scalar result; integer arithmetic uses the stack-only path",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "scale"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Rounds a number toward negative infinity at a decimal scale."
  },
  {
    "argumentKinds": [],
    "example": {
      "$formatNumber": {
        "decimals": 2,
        "value": 1234.5
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "decimals"
      },
      {
        "kind": "text",
        "name": "decimalSeparator"
      },
      {
        "kind": "text",
        "name": "groupSeparator"
      },
      {
        "kind": "boolean",
        "name": "grouping"
      },
      {
        "kind": "text",
        "name": "rounding"
      }
    ],
    "introducedIn": 6,
    "name": "$formatNumber",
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
        "decimals",
        "decimalSeparator",
        "groupSeparator",
        "grouping",
        "rounding"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Formats an exact number with explicit separators and no locale lookup."
  },
  {
    "argumentKinds": [
      "collection"
    ],
    "example": {
      "$fromEntries": [
        [
          [
            "a",
            1
          ]
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$fromEntries",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "unary"
    },
    "summary": "Builds an object from bounded two-item key-value arrays."
  }
] as const;

export const exprPart11 = {
  flatten: (options: FlattenOptions) => ({ $flatten: options } as Expression),
  flattenObject: (value: ValueExpr) => ({ $flattenObject: [value] } as Expression),
  floor: (options: FloorOptions) => ({ $floor: options } as Expression),
  formatNumber: (options: FormatNumberOptions) => ({ $formatNumber: options } as Expression),
  fromEntries: (value: ValueExpr) => ({ $fromEntries: [value] } as Expression),
} as const;
