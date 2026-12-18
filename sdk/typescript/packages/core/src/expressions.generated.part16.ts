import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type IsoWeekOptions = {
  value: ValueExpr;
};

export type JoinOptions = {
  items: ValueExpr;
  separator: ValueExpr;
  skipEmpty?: ValueExpr;
};

export const operatorCatalogPart16 = [
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isNumber": [
        7
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isNumber",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is a JSON number."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isObject": [
        {}
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isObject",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is a JSON object."
  },
  {
    "argumentKinds": [],
    "example": {
      "$isoWeek": {
        "value": "2025-01-01"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 5,
    "name": "$isoWeek",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value"
      ]
    },
    "summary": "Returns the ISO week-year and week number for a calendar date."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$isString": [
        "text"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$isString",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "unary"
    },
    "summary": "Checks whether a value is a JSON string."
  },
  {
    "argumentKinds": [],
    "example": {
      "$join": {
        "items": [
          "a",
          "b"
        ],
        "separator": "-"
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "items"
      },
      {
        "kind": "text",
        "name": "separator"
      },
      {
        "kind": "boolean",
        "name": "skipEmpty"
      }
    ],
    "introducedIn": 2,
    "name": "$join",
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
        "skipEmpty"
      ],
      "required": [
        "items",
        "separator"
      ]
    },
    "summary": "Joins string items with a separator and optional empty-item filtering."
  }
] as const;

export const exprPart16 = {
  isNumber: (value: ValueExpr) => ({ $isNumber: [value] } as Expression),
  isObject: (value: ValueExpr) => ({ $isObject: [value] } as Expression),
  isoWeek: (options: IsoWeekOptions) => ({ $isoWeek: options } as Expression),
  isString: (value: ValueExpr) => ({ $isString: [value] } as Expression),
  join: (options: JoinOptions) => ({ $join: options } as Expression),
} as const;
