import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type ParseNumberOptions = {
  value: ValueExpr;
  decimalSeparator?: ValueExpr;
  groupSeparator?: ValueExpr;
};

export type PartitionOptions = {
  from: ValueExpr;
  where: ValueExpr;
};

export type PercentOptions = {
  value: ValueExpr;
  total: ValueExpr;
};

export type PercentileOptions = {
  from: ValueExpr;
  percentile: ValueExpr;
  method?: ValueExpr;
};

export type PickOptions = {
  from: ValueExpr;
  keys: ValueExpr;
};

export const operatorCatalogPart25 = [
  {
    "argumentKinds": [],
    "example": {
      "$parseNumber": {
        "value": "1234.5"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "decimalSeparator"
      },
      {
        "kind": "text",
        "name": "groupSeparator"
      }
    ],
    "introducedIn": 6,
    "name": "$parseNumber",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "decimalSeparator",
        "groupSeparator"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Parses a decimal string using explicit separators without locale lookup."
  },
  {
    "argumentKinds": [],
    "example": {
      "$partition": {
        "from": [
          1,
          2
        ],
        "where": {
          "$gt": [
            "@item",
            1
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
        "name": "where"
      }
    ],
    "introducedIn": 6,
    "name": "$partition",
    "pure": true,
    "resources": {
      "allocation": "bounded result container and per-item evaluation state",
      "complexity": "O(n) in bounded input size",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "where"
      ]
    },
    "summary": "Splits source items into matched and unmatched arrays in source order."
  },
  {
    "argumentKinds": [],
    "example": {
      "$percent": {
        "total": 4,
        "value": 1
      }
    },
    "fields": [
      {
        "kind": "number",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "total"
      }
    ],
    "introducedIn": 6,
    "name": "$percent",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "total"
      ]
    },
    "summary": "Returns value divided by total as a percentage rounded to 18 places."
  },
  {
    "argumentKinds": [],
    "example": {
      "$percentile": {
        "from": [
          1,
          2,
          3
        ],
        "percentile": 0.5
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "number",
        "name": "percentile"
      },
      {
        "kind": "text",
        "name": "method"
      }
    ],
    "introducedIn": 6,
    "name": "$percentile",
    "pure": true,
    "resources": {
      "allocation": "bounded numeric scratch vector and one result value",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "method"
      ],
      "required": [
        "from",
        "percentile"
      ]
    },
    "summary": "Selects a numeric percentile using nearest-rank or linear interpolation."
  },
  {
    "argumentKinds": [],
    "example": {
      "$pick": {
        "from": {
          "a": 1,
          "b": 2
        },
        "keys": [
          "a"
        ]
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "collection",
        "name": "keys"
      }
    ],
    "introducedIn": 2,
    "name": "$pick",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "keys"
      ]
    },
    "summary": "Selects named fields from an object."
  }
] as const;

export const exprPart25 = {
  parseNumber: (options: ParseNumberOptions) => ({ $parseNumber: options } as Expression),
  partition: (options: PartitionOptions) => ({ $partition: options } as Expression),
  percent: (options: PercentOptions) => ({ $percent: options } as Expression),
  percentile: (options: PercentileOptions) => ({ $percentile: options } as Expression),
  pick: (options: PickOptions) => ({ $pick: options } as Expression),
} as const;
