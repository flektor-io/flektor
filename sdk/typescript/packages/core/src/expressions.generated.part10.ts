import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type EveryOptions = {
  from: ValueExpr;
  where: ValueExpr;
};

export type FilterOptions = {
  from: ValueExpr;
  where: ValueExpr;
};

export type FindOptions = {
  from: ValueExpr;
  where: ValueExpr;
};

export type FlatMapOptions = {
  from: ValueExpr;
  to: ValueExpr;
};

export const operatorCatalogPart10 = [
  {
    "argumentKinds": [],
    "example": {
      "$every": {
        "from": [
          1,
          2
        ],
        "where": {
          "$gt": [
            "@item",
            0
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
    "introducedIn": 3,
    "name": "$every",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "where"
      ]
    },
    "summary": "Returns true when every item matches, stopping at the first failure."
  },
  {
    "argumentKinds": [],
    "example": {
      "$filter": {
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
    "introducedIn": 2,
    "name": "$filter",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "where"
      ]
    },
    "summary": "Keeps source items whose predicate is truthy."
  },
  {
    "argumentKinds": [],
    "example": {
      "$find": {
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
    "introducedIn": 2,
    "name": "$find",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "where"
      ]
    },
    "summary": "Returns the first source item whose predicate is truthy."
  },
  {
    "argumentKinds": [
      "collection"
    ],
    "example": {
      "$first": [
        [
          1,
          2
        ]
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$first",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "unary"
    },
    "summary": "Returns the first array item, or null for an empty array."
  },
  {
    "argumentKinds": [],
    "example": {
      "$flatMap": {
        "from": [
          1,
          2
        ],
        "to": [
          "@item"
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
        "name": "to"
      }
    ],
    "introducedIn": 3,
    "name": "$flatMap",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "to"
      ]
    },
    "summary": "Maps each source item and concatenates bounded result arrays."
  }
] as const;

export const exprPart10 = {
  every: (options: EveryOptions) => ({ $every: options } as Expression),
  filter: (options: FilterOptions) => ({ $filter: options } as Expression),
  find: (options: FindOptions) => ({ $find: options } as Expression),
  first: (value: ValueExpr) => ({ $first: [value] } as Expression),
  flatMap: (options: FlatMapOptions) => ({ $flatMap: options } as Expression),
} as const;
