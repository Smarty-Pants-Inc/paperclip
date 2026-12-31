/** Canonical production API fallback contract. */
export const callApiAction = {
  "id": "call_api",
  "canonical": {
    "operationId": "call_api",
    "surfaces": [
      "live"
    ],
    "placement": "optional_agent_tool",
    "optionalGroup": "discovery",
    "requiredClaims": [
      "api:call"
    ],
    "taskModes": [
      "standard",
      "ask",
      "planning",
      "skill_test"
    ],
    "sideEffectClass": "company_write",
    "idempotency": "none",
    "disabledByDefault": false,
    "realBindingStatus": "live_codex",
    "realServiceBinding": "PaperclipRunnerToolAuthority",
    "prpEvidence": "Authenticated PRP tool input/result and existing HTTP route authorization/activity records.",
    "prpBindingStatus": "bound",
    "legacyAliases": []
  },
  "documentation": {
    "title": "Call the Paperclip API",
    "description": "Fallback only: call a discovered Paperclip API operation when dedicated tools lack the required operation or parameters. Uses the same route permissions as agent REST access. Prefer dedicated tools for common workflows; route denials still apply. Request fields go only in body. To save a non-sensitive GET response as an artifact for a local helper, use save_api_response. Small JSON responses return parsed JSON in result.data. Large ones read without responseText usually return result.artifact (with artifactId) and result.preview, no data; sensitive ones (secrets, credentials, exports) stay in result.data and are not saved as response artifacts. Use result.data whenever it is present. To read a large text response, make one download_artifact call if you have that tool and the artifact is at most 10 MiB. Otherwise, for large text responses only (JSON or text/*), read the artifact with GET /api/assets/{assetId}/content and responseText, in pages of at most 24576 bytes: each page is a string in result.data; continue at result.responseText.nextOffsetBytes until null and join the pages. Parse the joined text as JSON only when result.contentType is JSON; other text stays text.",
    "note": "Production HTTP fallback; does not grant privileges or replace dedicated tools."
  },
  "examples": {
    "call": {
      "operationId": "call_api",
      "input": {
        "operationId": "GET /api/companies/{companyId}/projects"
      }
    },
    "success": {
      "ok": true,
      "operationId": "call_api",
      "result": {}
    }
  },
  "live": {
    "order": 41,
    "descriptor": {
      "schema": "paperclip.semantic-tool.v1",
      "operationId": "call_api",
      "version": 1,
      "title": "Call the Paperclip API",
      "description": "Fallback only: call a discovered Paperclip API operation when dedicated tools lack the required operation or parameters. Uses the same route permissions as agent REST access. Prefer dedicated tools for common workflows; route denials still apply. Request fields go only in body. To save a non-sensitive GET response as an artifact for a local helper, use save_api_response. Small JSON responses return parsed JSON in result.data. Large ones read without responseText usually return result.artifact (with artifactId) and result.preview, no data; sensitive ones (secrets, credentials, exports) stay in result.data and are not saved as response artifacts. Use result.data whenever it is present. To read a large text response, make one download_artifact call if you have that tool and the artifact is at most 10 MiB. Otherwise, for large text responses only (JSON or text/*), read the artifact with GET /api/assets/{assetId}/content and responseText, in pages of at most 24576 bytes: each page is a string in result.data; continue at result.responseText.nextOffsetBytes until null and join the pages. Parse the joined text as JSON only when result.contentType is JSON; other text stays text.",
      "exposure": "optional",
      "requiredClaims": [
        "api:call"
      ],
      "allowedModes": [
        "standard",
        "ask",
        "planning",
        "skill_test"
      ],
      "inputSchema": {
        "type": "object",
        "properties": {
          "operationId": {
            "description": "Exact operationId returned by search_api, for example GET /api/projects/{id}. Do not guess identifiers.",
            "type": "string",
            "minLength": 1,
            "maxLength": 500
          },
          "pathParams": {
            "type": "object",
            "additionalProperties": {
              "type": "string"
            }
          },
          "query": {
            "type": "object",
            "additionalProperties": true
          },
          "body": {
            "description": "Request value matching the discovered schema. Required when the operation has a required request body, as most POST, PUT and PATCH operations do; all request fields go here. For JSON object or array requests, pass the object or array directly, never a JSON-encoded string. Strings are for text bodies or endpoints whose schema explicitly accepts a string.",
            "anyOf": [
              { "type": "object", "additionalProperties": true },
              { "type": "array", "items": {} },
              { "type": "string" },
              { "type": "number" },
              { "type": "boolean" },
              { "type": "null" }
            ]
          },
          "contentType": {
            "type": "string",
            "maxLength": 120
          },
          "responseText": {
            "description": "GET only, for text content only (JSON or text/*; binary is refused): return one UTF-8 page inline as a string in result.data, without saving another artifact. Offsets and limits are bytes: limitBytes 4 to 24576 (default 24576; larger is refused), offsetBytes default 0. result.responseText has offsetBytes, nextOffsetBytes and totalBytes: continue at nextOffsetBytes until null and join the pages. Parse the joined text as JSON only when result.contentType is JSON. Prefer a saved artifact for a stable snapshot. New live responses have a 1 GiB capture limit and a 4 GiB per-run budget. Existing larger assets stay readable in pages. If a live response returns an artifact, continue on its content operation.",
            "type": "object",
            "properties": {
              "offsetBytes": { "type": "integer", "minimum": 0, "maximum": 9007199254740991, "default": 0 },
              "limitBytes": { "type": "integer", "minimum": 4, "maximum": 24576, "default": 24576 }
            },
            "additionalProperties": false
          },
          "files": {
            "type": "array",
            "maxItems": 10,
            "items": {
              "type": "object",
              "properties": {
                "field": {
                  "type": "string"
                },
                "artifactId": {
                  "type": "string"
                },
                "path": {
                  "type": "string",
                  "description": "File relative to the active issue workspace. Remote files must first be uploaded as an artifact."
                }
              },
              "additionalProperties": false,
              "oneOf": [
                {
                  "properties": { "artifactId": {} },
                  "required": [
                    "artifactId"
                  ]
                },
                {
                  "properties": { "path": {} },
                  "required": [
                    "path"
                  ]
                }
              ]
            }
          }
        },
        "required": [
          "operationId"
        ],
        "additionalProperties": false
      },
      "outputSchema": {
        "type": "object",
        "additionalProperties": true
      }
    }
  },
  "scenario": null
} as const;
