import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type SwitchOptions = {
  value: ValueExpr;
  cases: ValueExpr;
  default?: ValueExpr;
};

export type TakeOptions = {
  from: ValueExpr;
  count: ValueExpr;
};

export type TemplateOptions = {
  template: ValueExpr;
  values: ValueExpr;
  escape?: ValueExpr;
  defaults?: ValueExpr;
};

export type TimeAddOptions = {
  value: ValueExpr;
  duration: ValueExpr;
  zone?: ValueExpr;
};

export type TimeBetweenOptions = {
  value: ValueExpr;
  start: ValueExpr;
  end: ValueExpr;
};

export const operatorCatalogPart34 = [
  {
    "argumentKinds": [],
    "example": {
      "$switch": {
        "cases": [
          {
            "then": "two",
            "when": 2
          }
        ],
        "default": "other",
        "value": 2
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "collection",
        "name": "cases"
      },
      {
        "kind": "any",
        "name": "default"
      }
    ],
    "introducedIn": 6,
    "name": "$switch",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n) in bounded input size",
      "outputBound": "one source value and active output-byte budget"
    },
    "result": "any",
    "shape": {
      "kind": "object",
      "optional": [
        "default"
      ],
      "required": [
        "value",
        "cases"
      ]
    },
    "summary": "Selects the first case whose value is canonically equal to the input."
  },
  {
    "argumentKinds": [],
    "example": {
      "$take": {
        "count": 2,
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
        "kind": "number",
        "name": "count"
      }
    ],
    "introducedIn": 3,
    "name": "$take",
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
        "count"
      ]
    },
    "summary": "Returns at most count leading items from an array."
  },
  {
    "argumentKinds": [],
    "example": {
      "$template": {
        "template": "Hello {{name}}",
        "values": {
          "name": "Ada"
        }
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "template"
      },
      {
        "kind": "object",
        "name": "values"
      },
      {
        "kind": "text",
        "name": "escape"
      },
      {
        "kind": "object",
        "name": "defaults"
      }
    ],
    "introducedIn": 6,
    "name": "$template",
    "pure": true,
    "resources": {
      "allocation": "bounded compiled placeholder plan and output buffer",
      "complexity": "O(1)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [
        "escape",
        "defaults"
      ],
      "required": [
        "template",
        "values"
      ]
    },
    "summary": "Substitutes bounded object paths into a pre-parsed template."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeAdd": {
        "duration": "P1M",
        "value": "2025-01-31T12:00:00Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "duration"
      },
      {
        "kind": "text",
        "name": "zone"
      }
    ],
    "introducedIn": 5,
    "name": "$timeAdd",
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
        "duration"
      ]
    },
    "summary": "Adds an ISO 8601 duration using calendar units in a named zone and elapsed clock units; week durations stand alone."
  },
  {
    "argumentKinds": [],
    "example": {
      "$timeBetween": {
        "end": "2025-01-03T00:00:00Z",
        "start": "2025-01-01T00:00:00Z",
        "value": "2025-01-02T00:00:00Z"
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "start"
      },
      {
        "kind": "text",
        "name": "end"
      }
    ],
    "introducedIn": 5,
    "name": "$timeBetween",
    "pure": true,
    "resources": {
      "allocation": "no result buffer",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "boolean",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "start",
        "end"
      ]
    },
    "summary": "Tests whether an RFC 3339 instant is within inclusive bounds."
  }
] as const;

export const exprPart34 = {
  switch: (options: SwitchOptions) => ({ $switch: options } as Expression),
  take: (options: TakeOptions) => ({ $take: options } as Expression),
  template: (options: TemplateOptions) => ({ $template: options } as Expression),
  timeAdd: (options: TimeAddOptions) => ({ $timeAdd: options } as Expression),
  timeBetween: (options: TimeBetweenOptions) => ({ $timeBetween: options } as Expression),
} as const;
