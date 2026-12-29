import type { Expression, ValueExpr } from './expressions.types.generated.js';



export const operatorCatalogPart39 = [
  {
    "argumentKinds": [
      "any"
    ],
    "example": {
      "$upper": [
        "flektor"
      ]
    },
    "fields": [],
    "introducedIn": 2,
    "name": "$upper",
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
    "summary": "Converts a value's display form to uppercase."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$uriParse": [
        "https://example.com/a"
      ]
    },
    "fields": [],
    "introducedIn": 6,
    "name": "$uriParse",
    "pure": true,
    "resources": {
      "allocation": "bounded parser or formatter buffer and result value",
      "complexity": "O(n)",
      "outputBound": "10,000 items or entries and active output-byte budget"
    },
    "result": "object",
    "shape": {
      "kind": "unary"
    },
    "summary": "Parses an absolute URI into normalized fields without credentials."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$urlDecode": [
        "hello%20world"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$urlDecode",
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
    "summary": "Decodes RFC 3986 percent-encoded component text."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$urlDecodePath": [
        "a%20b/c"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$urlDecodePath",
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
    "summary": "Decodes RFC 3986 path text while preserving slash separators."
  },
  {
    "argumentKinds": [
      "text"
    ],
    "example": {
      "$urlEncode": [
        "hello world"
      ]
    },
    "fields": [],
    "introducedIn": 3,
    "name": "$urlEncode",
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
    "summary": "Encodes text as an RFC 3986 URI component."
  }
] as const;

export const exprPart39 = {
  upper: (value: ValueExpr) => ({ $upper: [value] } as Expression),
  uriParse: (value: ValueExpr) => ({ $uriParse: [value] } as Expression),
  urlDecode: (value: ValueExpr) => ({ $urlDecode: [value] } as Expression),
  urlDecodePath: (value: ValueExpr) => ({ $urlDecodePath: [value] } as Expression),
  urlEncode: (value: ValueExpr) => ({ $urlEncode: [value] } as Expression),
} as const;
