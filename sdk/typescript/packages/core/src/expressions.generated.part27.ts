import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type ReduceOptions = {
  from: ValueExpr;
  initial: ValueExpr;
  with: ValueExpr;
};

export type RegexMatchOptions = {
  pattern: ValueExpr;
  value: ValueExpr;
};

export type RegexMatchAllOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  flags?: ValueExpr;
};

export type RegexReplaceOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  replacement: ValueExpr;
  flags?: ValueExpr;
};

export type RegexSplitOptions = {
  value: ValueExpr;
  pattern: ValueExpr;
  flags?: ValueExpr;
  limit?: ValueExpr;
};

export const operatorCatalogPart27 = [
  {
    "argumentKinds": [],
    "example": {
      "$reduce": {
        "from": [
          1,
          2
        ],
        "initial": 0,
        "with": {
          "$add": [
            "@accumulator",
            "@item"
          ]
        }
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "initial"
      },
      {
        "kind": "any",
        "name": "with"
      }
    ],
    "introducedIn": 6,
    "name": "$reduce",
    "pure": true,
    "resources": {
      "allocation": "bounded result container and per-item evaluation state",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "initial",
        "with"
      ]
    },
    "summary": "Folds a bounded array with @item and @accumulator references."
  },
  {
    "argumentKinds": [],
    "example": {
      "$regexMatch": {
        "pattern": "(fle)(ktor)",
        "value": "flektor"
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
    "name": "$regexMatch",
    "pure": true,
    "resources": {
      "allocation": "bounded compiled-pattern cache; match result is bounded",
      "complexity": "O(pattern × text); pattern ≤ 4 KiB, text ≤ 1 MiB",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "pattern",
        "value"
      ]
    },
    "summary": "Returns the first bounded regex match, its index, and numbered and named captures."
  },
  {
    "argumentKinds": [],
    "example": {
      "$regexMatchAll": {
        "pattern": "[0-9]",
        "value": "a1b2"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "pattern"
      },
      {
        "kind": "text",
        "name": "flags"
      }
    ],
    "introducedIn": 6,
    "name": "$regexMatchAll",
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
        "flags"
      ],
      "required": [
        "value",
        "pattern"
      ]
    },
    "summary": "Returns bounded full regex matches using the deterministic regex engine."
  },
  {
    "argumentKinds": [],
    "example": {
      "$regexReplace": {
        "pattern": "([0-9])",
        "replacement": "x$1",
        "value": "a1"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "pattern"
      },
      {
        "kind": "text",
        "name": "replacement"
      },
      {
        "kind": "text",
        "name": "flags"
      }
    ],
    "introducedIn": 6,
    "name": "$regexReplace",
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
        "flags"
      ],
      "required": [
        "value",
        "pattern",
        "replacement"
      ]
    },
    "summary": "Replaces bounded regex matches with capture-group references."
  },
  {
    "argumentKinds": [],
    "example": {
      "$regexSplit": {
        "pattern": ",",
        "value": "a,b"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "pattern"
      },
      {
        "kind": "text",
        "name": "flags"
      },
      {
        "kind": "number",
        "name": "limit"
      }
    ],
    "introducedIn": 6,
    "name": "$regexSplit",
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
        "flags",
        "limit"
      ],
      "required": [
        "value",
        "pattern"
      ]
    },
    "summary": "Splits text by bounded regex matches with a bounded result count."
  }
] as const;

export const exprPart27 = {
  reduce: (options: ReduceOptions) => ({ $reduce: options } as Expression),
  regexMatch: (options: RegexMatchOptions) => ({ $regexMatch: options } as Expression),
  regexMatchAll: (options: RegexMatchAllOptions) => ({ $regexMatchAll: options } as Expression),
  regexReplace: (options: RegexReplaceOptions) => ({ $regexReplace: options } as Expression),
  regexSplit: (options: RegexSplitOptions) => ({ $regexSplit: options } as Expression),
} as const;
