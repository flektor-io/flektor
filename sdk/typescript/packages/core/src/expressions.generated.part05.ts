import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type CountOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export type CountByOptions = {
  from: ValueExpr;
  by: ValueExpr;
};

export type CsvFormatOptions = {
  columns: ValueExpr;
  rows: ValueExpr;
};

export const operatorCatalogPart05 = [
  {
    "argumentKinds": [],
    "example": {
      "$count": {
        "from": [
          1,
          2,
          3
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
    "name": "$count",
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
    "summary": "Counts source items that satisfy the optional predicate."
  },
  {
    "argumentKinds": [],
    "example": {
      "$countBy": {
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
    "introducedIn": 3,
    "name": "$countBy",
    "pure": true,
    "resources": {
      "allocation": "bounded key index and result map",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "from",
        "by"
      ]
    },
    "summary": "Counts items by a canonically encoded grouping key."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$crc32": [
        "value"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$crc32",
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
    "summary": "Returns lowercase CRC-32/ISO-HDLC hex for canonical JSON bytes."
  },
  {
    "argumentKinds": [],
    "example": {
      "$csvFormat": {
        "columns": [
          "name"
        ],
        "rows": [
          {
            "name": "Ada"
          }
        ]
      }
    },
    "fields": [
      {
        "kind": "collection",
        "name": "columns"
      },
      {
        "kind": "collection",
        "name": "rows"
      }
    ],
    "introducedIn": 6,
    "name": "$csvFormat",
    "pure": true,
    "resources": {
      "allocation": "bounded parser or formatter buffer and result value",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "columns",
        "rows"
      ]
    },
    "summary": "Formats a bounded inline table as RFC 4180 CSV with CRLF line endings."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$csvParse": [
        "name\r\nAda"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$csvParse",
    "pure": true,
    "resources": {
      "allocation": "bounded parser or formatter buffer and result value",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "unary"
    },
    "summary": "Parses a bounded CSV table whose first row contains unique column names."
  }
] as const;

export const exprPart05 = {
  count: (options: CountOptions) => ({ $count: options } as Expression),
  countBy: (options: CountByOptions) => ({ $countBy: options } as Expression),
  crc32: (value: ValueExpr) => ({ $crc32: [value] } as Expression),
  csvFormat: (options: CsvFormatOptions) => ({ $csvFormat: options } as Expression),
  csvParse: (value: ValueExpr) => ({ $csvParse: [value] } as Expression),
} as const;
