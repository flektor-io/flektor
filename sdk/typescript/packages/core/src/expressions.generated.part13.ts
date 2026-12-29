import type { Expression, ValueExpr } from './expressions.types.generated.js';

export type HasOptions = {
  from: ValueExpr;
  path: ValueExpr;
};

export type HashBucketOptions = {
  value: ValueExpr;
  salt: ValueExpr;
  buckets: ValueExpr;
};

export type HmacOptions = {
  algorithm: ValueExpr;
  key: ValueExpr;
  value: ValueExpr;
};

export const operatorCatalogPart13 = [
  {
    "argumentKinds": [],
    "example": {
      "$has": {
        "from": {
          "a": 1
        },
        "path": "a"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "from"
      },
      {
        "kind": "text",
        "name": "path"
      }
    ],
    "introducedIn": 3,
    "name": "$has",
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
        "from",
        "path"
      ]
    },
    "summary": "Checks whether a bounded path exists in a value."
  },
  {
    "argumentKinds": [],
    "example": {
      "$hashBucket": {
        "buckets": 10,
        "salt": "release",
        "value": "tenant-1"
      }
    },
    "fields": [
      {
        "kind": "any",
        "name": "value"
      },
      {
        "kind": "text",
        "name": "salt"
      },
      {
        "kind": "number",
        "name": "buckets"
      }
    ],
    "introducedIn": 3,
    "name": "$hashBucket",
    "pure": true,
    "resources": {
      "allocation": "canonical byte buffer and bounded digest result",
      "complexity": "O(n)",
      "outputBound": "one JSON scalar"
    },
    "result": "number",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "value",
        "salt",
        "buckets"
      ]
    },
    "summary": "Assigns canonical input to a stable hash bucket using unbiased reduction."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$hexDecode": [
        "4869"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$hexDecode",
    "pure": true,
    "resources": {
      "allocation": "bounded result allocation",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "collection",
    "shape": {
      "kind": "unary"
    },
    "summary": "Decodes hexadecimal text into a bounded byte array."
  },
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$hexEncode": [
        "Hi"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$hexEncode",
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
    "summary": "Encodes UTF-8 text or a byte array as lowercase hexadecimal."
  },
  {
    "argumentKinds": [],
    "example": {
      "$hmac": {
        "algorithm": "sha256",
        "key": "@secret.signing",
        "value": {
          "id": 1
        }
      }
    },
    "fields": [
      {
        "kind": "text",
        "name": "algorithm"
      },
      {
        "kind": "text",
        "name": "key"
      },
      {
        "kind": "any",
        "name": "value"
      }
    ],
    "introducedIn": 3,
    "name": "$hmac",
    "pure": true,
    "resources": {
      "allocation": "canonical byte buffer and bounded digest result",
      "complexity": "O(n)",
      "outputBound": "active output-byte budget"
    },
    "result": "text",
    "shape": {
      "kind": "object",
      "optional": [],
      "required": [
        "algorithm",
        "key",
        "value"
      ]
    },
    "summary": "Signs canonical JSON bytes with a secret key using HMAC-SHA-256 or HMAC-SHA-512; the output is not redacted."
  }
] as const;

export const exprPart13 = {
  has: (options: HasOptions) => ({ $has: options } as Expression),
  hashBucket: (options: HashBucketOptions) => ({ $hashBucket: options } as Expression),
  hexDecode: (value: ValueExpr) => ({ $hexDecode: [value] } as Expression),
  hexEncode: (value: ValueExpr) => ({ $hexEncode: [value] } as Expression),
  hmac: (options: HmacOptions) => ({ $hmac: options } as Expression),
} as const;
