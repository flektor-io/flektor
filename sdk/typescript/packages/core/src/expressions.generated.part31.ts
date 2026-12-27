import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type SliceOptions = {
  from: ValueExpr;
  start?: ValueExpr;
  offset?: ValueExpr;
  count?: ValueExpr;
};

export type SomeOptions = {
  from: ValueExpr;
  where: ValueExpr;
};

export type SortOptions = {
  from: ValueExpr;
  by?: ValueExpr;
  order?: ValueExpr;
};

export type SortByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};

export const operatorCatalogPart31 = [
  {
    "argumentKinds": [],
    "example": {
      "$slice": {
        "count": 1,
        "from": [
          1,
          2,
          3
        ],
        "start": 1
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "number",
        "name": "start"
      },
      {
        "kind": "number",
        "name": "offset"
      },
      {
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 2,
    "name": "$slice",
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
        "start",
        "offset",
        "count"
      ],
      "required": [
        "from"
      ]
    },
    "summary": "Returns a bounded slice of a collection."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$slugify": [
        "Hello World"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$slugify",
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
    "summary": "Builds an ASCII slug using pinned NFKD normalization tables."
  },
  {
    "argumentKinds": [],
    "example": {
      "$some": {
        "from": [
          1,
          2
        ],
        "where": {
          "$eq": [
            "@item",
            2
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
    "name": "$some",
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
    "summary": "Returns true when an item matches, stopping at the first match."
  },
  {
    "argumentKinds": [],
    "example": {
      "$sort": {
        "from": [
          3,
          1,
          2
        ],
        "order": "ASC"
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
      },
      {
        "kind": "text",
        "name": "order"
      }
    ],
    "introducedIn": 2,
    "name": "$sort",
    "pure": true,
    "resources": {
      "allocation": "scratch vector and bounded result array; no per-key allocation",
      "complexity": "O(n log n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "object",
      "optional": [
        "by",
        "order"
      ],
      "required": [
        "from"
      ]
    },
    "summary": "Stably sorts a collection by typed JSON order or one or more paths."
  },
  {
    "argumentKinds": [],
    "example": {
      "$sortBy": {
        "by": [
          {
            "nulls": "last",
            "order": "asc",
            "path": "n"
          }
        ],
        "from": [
          {
            "n": 2
          },
          {
            "n": 1
          }
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "from"
      },
      {
        "kind": "collection",
        "name": "by"
      }
    ],
    "introducedIn": 3,
    "name": "$sortBy",
    "pure": true,
    "resources": {
      "allocation": "scratch vector and bounded result array; no per-key allocation",
      "complexity": "O(n log n)",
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
    "summary": "Stable-sorts items by typed multi-key paths, directions, and null placement."
  }
] as const;

export const exprPart31 = {
  slice: (options: SliceOptions) => ({ $slice: options } as Expression),
  slugify: (value: ValueExpr) => ({ $slugify: [value] } as Expression),
  some: (options: SomeOptions) => ({ $some: options } as Expression),
  sort: (options: SortOptions) => ({ $sort: options } as Expression),
  sortBy: (options: SortByOptions) => ({ $sortBy: options } as Expression),
} as const;
