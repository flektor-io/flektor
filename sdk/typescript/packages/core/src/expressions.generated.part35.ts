import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type TimeCompareOptions = {
  left: ValueExpr;
  right: ValueExpr;
};

export type TimeDiffOptions = {
  from: ValueExpr;
  to: ValueExpr;
  unit?: ValueExpr;
};

export type TimeFormatOptions = {
  value: ValueExpr;
  format: ValueExpr;
  zone?: ValueExpr;
};

export type TimeParseOptions = {
  value: ValueExpr;
  format?: ValueExpr;
  zone?: ValueExpr;
};

export type TimeToEpochOptions = {
  value: ValueExpr;
  unit?: ValueExpr;
};

export const operatorCatalogPart35 = [
  {
    "argumentKinds": [],
    "example": {
      "$timeCompare": {
        "left": "2025-01-01T00:00:00Z",
        "right": "2025-01-02T00:00:00Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "left"
      },
      {
        "kind": "text",
        "name": "right"
      }
    ],
    "introducedIn": 5,
    "name": "$timeCompare",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "left",
        "right"
      ]
    },
    "summary": "Compares two RFC 3339 instants and returns -1, 0, or 1."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeDiff": {
        "from": "2025-01-01T00:00:00Z",
        "to": "2025-01-01T00:00:02Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "from"
      },
      {
        "kind": "text",
        "name": "to"
      },
      {
        "kind": "text",
        "name": "unit"
      }
    ],
    "introducedIn": 5,
    "name": "$timeDiff",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "unit"
      ],
      "required": [
        "from",
        "to"
      ]
    },
    "summary": "Returns a signed elapsed instant difference, truncated toward zero in the selected unit."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeFormat": {
        "format": "YYYY-MM-DDTHH:mm:ssZ",
        "value": "2025-01-02T03:04:05Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "format"
      },
      {
        "kind": "text",
        "name": "zone"
      }
    ],
    "introducedIn": 5,
    "name": "$timeFormat",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "zone"
      ],
      "required": [
        "value",
        "format"
      ]
    },
    "summary": "Formats an RFC 3339 instant with one of the documented date-time patterns."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeParse": {
        "value": "2025-01-02T03:04:05Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "format"
      },
      {
        "kind": "text",
        "name": "zone"
      }
    ],
    "introducedIn": 5,
    "name": "$timeParse",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "format",
        "zone"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Parses RFC 3339 or a documented date-time pattern and returns a UTC RFC 3339 instant."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeToEpoch": {
        "value": "1970-01-01T00:00:01Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "unit"
      }
    ],
    "introducedIn": 5,
    "name": "$timeToEpoch",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [
        "unit"
      ],
      "required": [
        "value"
      ]
    },
    "summary": "Converts an RFC 3339 instant to checked Unix seconds or milliseconds, truncated toward zero."
  }
] as const;

export const exprPart35 = {
  timeCompare: (options: TimeCompareOptions) => ({ $timeCompare: options } as Expression),
  timeDiff: (options: TimeDiffOptions) => ({ $timeDiff: options } as Expression),
  timeFormat: (options: TimeFormatOptions) => ({ $timeFormat: options } as Expression),
  timeParse: (options: TimeParseOptions) => ({ $timeParse: options } as Expression),
  timeToEpoch: (options: TimeToEpochOptions) => ({ $timeToEpoch: options } as Expression),
} as const;
