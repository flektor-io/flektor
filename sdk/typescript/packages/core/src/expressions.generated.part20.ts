import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type MapKeysOptions = {
  from: ValueExpr;
  to: ValueExpr;
};

export type MapValuesOptions = {
  from: ValueExpr;
  to: ValueExpr;
};

export type MaskOptions = {
  value: ValueExpr;
  visible: ValueExpr;
  character?: ValueExpr;
};

export type MathOptions = {
  formula: string;
  vars?: ValueExpr;
};

export type MaxOptions = {
  from: ValueExpr;
  where?: ValueExpr;
  select?: ValueExpr;
};

export const operatorCatalogPart20 = [
  {
    "argumentKinds": [],
    "example": {
      "$mapKeys": {
        "from": {
          "a": 1
        },
        "to": "@item"
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "to"
      }
    ],
    "introducedIn": 6,
    "name": "$mapKeys",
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
        "to"
      ]
    },
    "summary": "Maps canonical object keys through a bounded expression."
  },
  {
    "argumentKinds": [],
    "example": {
      "$mapValues": {
        "from": {
          "a": 1
        },
        "to": "@item"
      }
    },
    "fields": [
      {
        "kind": "object",
        "name": "from"
      },
      {
        "kind": "any",
        "name": "to"
      }
    ],
    "introducedIn": 6,
    "name": "$mapValues",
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
        "to"
      ]
    },
    "summary": "Maps object values through a bounded expression."
  },
  {
    "argumentKinds": [],
    "example": {
      "$mask": {
        "value": "12345678",
        "visible": 4
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "value"
      },
      {
        "kind": "number",
        "name": "visible"
      },
      {
        "kind": "text",
        "name": "character"
      }
    ],
    "introducedIn": 6,
    "name": "$mask",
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
        "character"
      ],
      "required": [
        "value",
        "visible"
      ]
    },
    "summary": "Masks all but the requested trailing Unicode scalars."
  },
  {
    "argumentKinds": [],
    "example": {
      "$math": {
        "formula": "x + 1",
        "vars": {
          "x": 2
        }
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "formula"
      },
      {
        "kind": "object",
        "name": "vars"
      }
    ],
    "introducedIn": 2,
    "name": "$math",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(1)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "formula"
    },
    "summary": "Evaluates a deterministic arithmetic formula."
  },
  {
    "argumentKinds": [],
    "example": {
      "$max": {
        "from": [
          2,
          4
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
    "name": "$max",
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
    "summary": "Returns the greatest selected numeric value."
  }
] as const;

export const exprPart20 = {
  mapKeys: (options: MapKeysOptions) => ({ $mapKeys: options } as Expression),
  mapValues: (options: MapValuesOptions) => ({ $mapValues: options } as Expression),
  mask: (options: MaskOptions) => ({ $mask: options } as Expression),
  math: (options: MathOptions) => ({ $math: options } as Expression),
  max: (options: MaxOptions) => ({ $max: options } as Expression),
} as const;
