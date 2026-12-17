import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type DateAddDaysOptions = {
  value: ValueExpr;
  days: ValueExpr;
};

export type DateAddMonthsOptions = {
  value: ValueExpr;
  months: ValueExpr;
};

export type DateAddYearsOptions = {
  value: ValueExpr;
  years: ValueExpr;
};

export type DateCompareOptions = {
  left: ValueExpr;
  right: ValueExpr;
};

export type DateDiffOptions = {
  from: ValueExpr;
  to: ValueExpr;
  unit?: ValueExpr;
};

export const operatorCatalogPart06 = [
  {
    "argumentKinds": [],
    "example": {
      "$dateAddDays": {
        "days": 1,
        "value": {
          "__flektor_date": "2025-01-01"
        }
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "days"
      }
    ],
    "introducedIn": 2,
    "name": "$dateAddDays",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "days"
      ]
    },
    "summary": "Adds calendar days to a tagged date or YYYY-MM-DD string and returns a tagged date."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dateAddMonths": {
        "months": 1,
        "value": "2025-01-31"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "months"
      }
    ],
    "introducedIn": 5,
    "name": "$dateAddMonths",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "months"
      ]
    },
    "summary": "Adds calendar months and clamps to the final day of the target month."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dateAddYears": {
        "value": "2024-02-29",
        "years": 1
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "years"
      }
    ],
    "introducedIn": 5,
    "name": "$dateAddYears",
    "pure": true,
    "resources": {
      "allocation": "one bounded result value",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "years"
      ]
    },
    "summary": "Adds calendar years and clamps leap days to the final day of February."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dateCompare": {
        "left": {
          "__flektor_date": "2025-01-01"
        },
        "right": {
          "__flektor_date": "2025-01-02"
        }
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "left"
      },
      {
        "kind": "any",
        "name": "right"
      }
    ],
    "introducedIn": 2,
    "name": "$dateCompare",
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
    "summary": "Compares tagged dates or YYYY-MM-DD strings and returns -1, 0, or 1."
  },
  {
    "argumentKinds": [],
    "example": {
      "$dateDiff": {
        "from": "2025-01-01",
        "to": "2025-01-03"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "to"
      },
      {
        "kind": "text",
        "name": "unit"
      }
    ],
    "introducedIn": 5,
    "name": "$dateDiff",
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
    "summary": "Returns the signed difference between calendar dates in days, months, or years."
  }
] as const;

export const exprPart06 = {
  dateAddDays: (options: DateAddDaysOptions) => ({ $dateAddDays: options } as Expression),
  dateAddMonths: (options: DateAddMonthsOptions) => ({ $dateAddMonths: options } as Expression),
  dateAddYears: (options: DateAddYearsOptions) => ({ $dateAddYears: options } as Expression),
  dateCompare: (options: DateCompareOptions) => ({ $dateCompare: options } as Expression),
  dateDiff: (options: DateDiffOptions) => ({ $dateDiff: options } as Expression),
} as const;
