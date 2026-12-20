import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type WeightedPickOptions = {
  value: ValueExpr;
  salt: ValueExpr;
  choices: ValueExpr;
};

export const operatorCatalogPart41 = [
  {
    "argumentKinds": [],
    "example": {
      "$weightedPick": {
        "choices": [
          [
            "12",
            80
          ],
          [
            "13",
            20
          ]
        ],
        "salt": "policy-7",
        "value": "tenant-1"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "salt"
      },
      {
        "kind": "collection",
        "name": "choices"
      }
    ],
    "introducedIn": 9,
    "name": "$weightedPick",
    "pure": true,
    "resources": {
      "allocation": "canonical byte buffer, bounded choice scan, and selected value",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "salt",
        "choices"
      ]
    },
    "summary": "Selects a value from bounded integer weights using a stable canonical key."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$xmlParse": [
        "<item>value</item>"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$xmlParse",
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
    "summary": "Parses a bounded XML element tree with DTDs and entity declarations disabled."
  },
  {
    "argumentKinds": [
      "any",
      "any"
    ],
    "example": {
      "$xor": [
        true,
        false
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$xor",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Returns true when exactly one input is truthy."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$xxhash": [
        "value"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$xxhash",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns lowercase xxHash64 hex for canonical JSON bytes with seed zero."
  },
  {
    "argumentKinds": [
      "collection",
      "collection"
    ],
    "example": {
      "$zip": [
        [
          1,
          2
        ],
        [
          "a"
        ]
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$zip",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "arity": 2,
      "kind": "fixedArray"
    },
    "summary": "Pairs two arrays and truncates to the shorter input."
  }
] as const;

export const exprPart41 = {
  weightedPick: (options: WeightedPickOptions) => ({ $weightedPick: options } as Expression),
  xmlParse: (value: ValueExpr) => ({ $xmlParse: [value] } as Expression),
  xor: (left: ValueExpr, right: ValueExpr) => ({ $xor: [left, right] } as Expression),
  xxhash: (value: ValueExpr) => ({ $xxhash: [value] } as Expression),
  zip: (left: ValueExpr, right: ValueExpr) => ({ $zip: [left, right] } as Expression),
} as const;
