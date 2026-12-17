import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type RegexTestOptions = {
  pattern: ValueExpr;
  value: ValueExpr;
};

export type RenameOptions = {
  from: ValueExpr;
  oldKey: ValueExpr;
  newKey: ValueExpr;
};

export type RepeatOptions = {
  value: ValueExpr;
  count: ValueExpr;
};

export const operatorCatalogPart28 = [
  {
    "argumentKinds": [],
    "example": {
      "$regexTest": {
        "pattern": "^hello$",
        "value": "hello"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "pattern"
      },
      {
        "kind": "text",
        "name": "value"
      }
    ],
    "introducedIn": 3,
    "name": "$regexTest",
    "pure": true,
    "resources": {
      "allocation": "bounded compiled-pattern cache; match result is bounded",
      "complexity": "O(pattern × text); pattern ≤ 4 KiB, text ≤ 1 MiB",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "pattern",
        "value"
      ]
    },
    "summary": "Tests bounded text against a linear-time regular expression."
  },
  {
    "argumentKinds": [],
    "example": {
      "$rename": {
        "from": {
          "a": 1
        },
        "newKey": "b",
        "oldKey": "a"
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "text",
        "name": "oldKey"
      },
      {
        "kind": "text",
        "name": "newKey"
      }
    ],
    "introducedIn": 6,
    "name": "$rename",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "oldKey",
        "newKey"
      ]
    },
    "summary": "Renames a top-level object key without mutating the input."
  },
  {
    "argumentKinds": [],
    "example": {
      "$repeat": {
        "count": 2,
        "value": "ab"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 6,
    "name": "$repeat",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "count"
      ]
    },
    "summary": "Repeats text a bounded number of times."
  },
  {
    "argumentKinds": [
      "any",
      "any",
      "any"
    ],
    "example": {
      "$replace": [
        "a-b",
        "-",
        "_"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$replace",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "arity": 3,
      "kind": "fixedArray"
    },
    "summary": "Replaces each occurrence of a search string in a display value."
  },
  {
    "argumentKinds": [
      "collection"
    ],
    "example": {
      "$reverse": [
        [
          1,
          2
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$reverse",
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
    "summary": "Returns an array with its items in reverse order."
  }
] as const;

export const exprPart28 = {
  regexTest: (options: RegexTestOptions) => ({ $regexTest: options } as Expression),
  rename: (options: RenameOptions) => ({ $rename: options } as Expression),
  repeat: (options: RepeatOptions) => ({ $repeat: options } as Expression),
  replace: (source: ValueExpr, search: ValueExpr, replacement: ValueExpr) => ({ $replace: [source, search, replacement] } as Expression),
  reverse: (value: ValueExpr) => ({ $reverse: [value] } as Expression),
} as const;
