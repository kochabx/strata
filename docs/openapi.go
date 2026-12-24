package docs

// OpenAPIJSON is the canonical API description served by the HTTP server.
var OpenAPIJSON = []byte(`{
  "openapi": "3.1.0",
  "jsonSchemaDialect": "https://spec.openapis.org/oas/3.1/dialect/base",
  "info": {
    "title": "Strata API",
    "description": "API documentation for Strata. Errors use standard HTTP status codes and a consistent response envelope. When server.auth.enabled is true, every /v1 route and /mcp require a Bearer token; /health, /ready, /metrics and /openapi stay public.",
    "version": "2.0.0"
  },
  "servers": [
    {
      "url": "/"
    }
  ],
  "paths": {
    "/health": {
      "get": {
        "summary": "Process liveness",
        "responses": {
          "200": {
            "description": "Process liveness"
          }
        }
      }
    },
    "/ready": {
      "get": {
        "summary": "Database migration and source-root readiness",
        "responses": {
          "200": {
            "description": "Database migration and source-root readiness"
          },
          "503": {
            "description": "Database schema or source roots unavailable"
          }
        }
      }
    },
    "/metrics": {
      "get": {
        "summary": "Prometheus metrics",
        "responses": {
          "200": {
            "description": "Prometheus metrics"
          }
        }
      }
    },
    "/v1/files": {
      "get": {
        "summary": "List live and archived files",
        "description": "List live files and committed archives with cursor pagination. Scope defaults to local in online mode, archived in archive mode and all in hybrid mode.",
        "operationId": "listFiles",
        "tags": [
          "files"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "parameters": [
          {
            "name": "source",
            "in": "query",
            "schema": {
              "type": "string",
              "maxLength": 4096
            },
            "description": " Maximum 4096 UTF-8 bytes."
          },
          {
            "name": "name",
            "in": "query",
            "schema": {
              "type": "string",
              "maxLength": 4096
            },
            "description": " Maximum 4096 UTF-8 bytes."
          },
          {
            "name": "fingerprint",
            "in": "query",
            "schema": {
              "type": "string",
              "maxLength": 4096
            },
            "description": " Maximum 4096 UTF-8 bytes."
          },
          {
            "name": "contains",
            "in": "query",
            "description": "Fast contains match for file path. Maximum 4096 UTF-8 bytes.",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "pattern",
            "in": "query",
            "description": "Regular expression match for file path. Maximum 1024 UTF-8 bytes.",
            "schema": {
              "type": "string",
              "maxLength": 1024
            }
          },
          {
            "name": "range",
            "in": "query",
            "description": "Relative time range, for example 1h, 1d, or 7d. Matches files whose span from creation to last write overlaps it. Cannot be used with start or end. Maximum 4096 UTF-8 bytes.",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "start",
            "in": "query",
            "description": "Start time, YYYY-MM-DD or RFC3339. Maximum 4096 UTF-8 bytes.",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "end",
            "in": "query",
            "description": "End time, YYYY-MM-DD or RFC3339. Date-only values include the whole day. Maximum 4096 UTF-8 bytes.",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "limit",
            "in": "query",
            "schema": {
              "type": "integer",
              "default": 1000,
              "minimum": 1,
              "maximum": 1000
            }
          },
          {
            "name": "cursor",
            "in": "query",
            "description": "Opaque next_cursor from the preceding page; keep the same filters.",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "start_unix",
            "in": "query",
            "description": "Start of time window in Unix seconds.",
            "schema": {
              "type": "integer"
            }
          },
          {
            "name": "end_unix",
            "in": "query",
            "description": "End of time window in Unix seconds.",
            "schema": {
              "type": "integer"
            }
          },
          {
            "name": "group",
            "in": "query",
            "description": "Exact display group",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "machine_id",
            "in": "query",
            "description": "Exact producing machine ID",
            "schema": {
              "type": "string",
              "maxLength": 4096
            }
          },
          {
            "name": "scope",
            "in": "query",
            "description": "Explicit unavailable scopes return 400. In online and archive modes, all selects the available location.",
            "schema": {
              "type": "string",
              "enum": [
                "all",
                "local",
                "archived"
              ]
            }
          }
        ],
        "responses": {
          "200": {
            "description": "Files",
            "content": {
              "application/json": {
                "schema": {
                  "allOf": [
                    {
                      "$ref": "#/components/schemas/ResponseEnvelope"
                    },
                    {
                      "type": "object",
                      "properties": {
                        "data": {
                          "$ref": "#/components/schemas/FilesResult"
                        }
                      }
                    }
                  ]
                }
              }
            }
          },
          "400": {
            "$ref": "#/components/responses/BadRequest"
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          },
          "403": {
            "$ref": "#/components/responses/Forbidden"
          },
          "504": {
            "description": "Query execution deadline exceeded"
          }
        }
      }
    },
    "/v1/files/search": {
      "post": {
        "summary": "Search file contents",
        "operationId": "searchFiles",
        "tags": [
          "files"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "$ref": "#/components/schemas/SearchRequest"
              }
            }
          }
        },
        "responses": {
          "200": {
            "description": "Matches; redacted by server policy",
            "content": {
              "application/json": {
                "schema": {
                  "allOf": [
                    {
                      "$ref": "#/components/schemas/ResponseEnvelope"
                    },
                    {
                      "type": "object",
                      "properties": {
                        "data": {
                          "$ref": "#/components/schemas/SearchResult"
                        }
                      }
                    }
                  ]
                }
              }
            }
          },
          "400": {
            "$ref": "#/components/responses/BadRequest"
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          },
          "403": {
            "$ref": "#/components/responses/Forbidden"
          },
          "504": {
            "description": "Query execution deadline exceeded"
          }
        },
        "description": "Search live files or archives. Archive searches require a time window start or filename pattern. Online searches can run without a time window."
      }
    },
    "/v1/files/aggregate": {
      "post": {
        "summary": "Aggregate file contents (Map-Reduce)",
        "operationId": "aggregateFiles",
        "tags": [
          "files"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": {
                "type": "object"
              }
            }
          }
        },
        "responses": {
          "200": {
            "description": "Top-N grouped counts and stats; redacted before extraction",
            "content": {
              "application/json": {
                "schema": {
                  "$ref": "#/components/schemas/ResponseEnvelope"
                }
              }
            }
          },
          "400": {
            "$ref": "#/components/responses/BadRequest"
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          },
          "403": {
            "$ref": "#/components/responses/Forbidden"
          },
          "504": {
            "description": "Query execution deadline exceeded"
          }
        },
        "description": "Aggregate matching lines across live files and archives using group_by or extract_regex with optional time_bucket."
      }
    },
    "/v1/files/read": {
      "get": {
        "summary": "Read lines or the tail of one file",
        "operationId": "readFile",
        "tags": [
          "files"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "parameters": [
          {
            "name": "archive_id",
            "in": "query",
            "description": "Archive ID",
            "schema": {
              "type": "integer"
            }
          },
          {
            "name": "location",
            "in": "query",
            "schema": {
              "type": "string",
              "enum": [
                "local",
                "archived"
              ]
            },
            "description": "Empty prefers the live file and falls back to the latest archive"
          },
          {
            "name": "machine_id",
            "in": "query",
            "description": "Required when several agents serve the source",
            "schema": {
              "type": "string"
            }
          },
          {
            "name": "source",
            "in": "query",
            "description": "Source name",
            "schema": {
              "type": "string"
            }
          },
          {
            "name": "name",
            "in": "query",
            "description": "Source-relative filename",
            "schema": {
              "type": "string"
            }
          },
          {
            "name": "from",
            "in": "query",
            "description": "First line (1-based)",
            "schema": {
              "type": "integer"
            }
          },
          {
            "name": "count",
            "in": "query",
            "description": "Lines from from, at most 1000, default 100",
            "schema": {
              "type": "integer"
            }
          },
          {
            "name": "tail",
            "in": "query",
            "description": "Last N lines instead, at most 1000",
            "schema": {
              "type": "integer"
            }
          }
        ],
        "responses": {
          "200": {
            "description": "Lines; redacted by server policy",
            "content": {
              "application/json": {
                "schema": {
                  "allOf": [
                    {
                      "$ref": "#/components/schemas/ResponseEnvelope"
                    },
                    {
                      "type": "object",
                      "properties": {
                        "data": {
                          "$ref": "#/components/schemas/ReadResult"
                        }
                      }
                    }
                  ]
                }
              }
            }
          },
          "404": {
            "$ref": "#/components/responses/NotFound"
          },
          "400": {
            "$ref": "#/components/responses/BadRequest"
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          },
          "403": {
            "$ref": "#/components/responses/Forbidden"
          },
          "504": {
            "description": "Query execution deadline exceeded"
          }
        }
      }
    },
    "/v1/nodes": {
      "get": {
        "summary": "List live agents",
        "description": "Nodes with no sources visible to the caller are omitted. Each node lists only the sources visible to the caller.",
        "operationId": "listNodes",
        "tags": [
          "cluster"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "responses": {
          "200": {
            "description": "Live agents (array)",
            "content": {
              "application/json": {
                "schema": {
                  "allOf": [
                    {
                      "$ref": "#/components/schemas/ResponseEnvelope"
                    },
                    {
                      "type": "object",
                      "properties": {
                        "data": {
                          "type": "array",
                          "items": {
                            "$ref": "#/components/schemas/Node"
                          }
                        }
                      }
                    }
                  ]
                }
              }
            }
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          }
        }
      }
    },
    "/v1/status": {
      "get": {
        "summary": "Job progress and archive cold-storage state",
        "operationId": "checkStatus",
        "tags": [
          "files"
        ],
        "security": [
          {
            "bearer": []
          },
          {}
        ],
        "parameters": [
          {
            "name": "job_id",
            "in": "query",
            "description": "Archive job ID. Requests carrying job_id require an unrestricted token.",
            "schema": {
              "type": "string"
            }
          },
          {
            "name": "archive_id",
            "in": "query",
            "description": "Archive ID",
            "schema": {
              "type": "integer"
            }
          }
        ],
        "responses": {
          "200": {
            "description": "Status",
            "content": {
              "application/json": {
                "schema": {
                  "allOf": [
                    {
                      "$ref": "#/components/schemas/ResponseEnvelope"
                    },
                    {
                      "type": "object",
                      "properties": {
                        "data": {
                          "$ref": "#/components/schemas/StatusResult"
                        }
                      }
                    }
                  ]
                }
              }
            }
          },
          "400": {
            "$ref": "#/components/responses/BadRequest"
          },
          "401": {
            "$ref": "#/components/responses/Unauthorized"
          },
          "403": {
            "$ref": "#/components/responses/Forbidden"
          },
          "504": {
            "description": "Query execution deadline exceeded"
          }
        }
      }
    },
    "/mcp": {
      "post": {
        "summary": "MCP Streamable HTTP endpoint",
        "description": "Requires MCP 2026-07-28. Tools list_sources, list_files, read_file, and search_content (read-only; thawing is CLI-only); resource strata://sources; prompt investigate-logs.",
        "operationId": "mcp",
        "tags": [
          "mcp"
        ],
        "security": [
          {
            "bearer": []
          }
        ],
        "responses": {
          "200": {
            "description": "JSON-RPC response"
          },
          "401": {
            "description": "Missing or invalid Bearer token; WWW-Authenticate is set"
          }
        }
      }
    }
  },
  "components": {
    "responses": {
      "BadRequest": {
        "description": "Invalid request",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "Conflict": {
        "description": "Resource already exists",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "NotFound": {
        "description": "Resource not found",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "RequestTimeout": {
        "description": "Request canceled",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "GatewayTimeout": {
        "description": "Operation timeout",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "InternalServerError": {
        "description": "Internal server error",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "Unauthorized": {
        "description": "Missing or invalid Bearer token",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      },
      "Forbidden": {
        "description": "The token may not read this source",
        "content": {
          "application/problem+json": {
            "schema": {
              "$ref": "#/components/schemas/ProblemDetails"
            }
          }
        }
      }
    },
    "schemas": {
      "JobStatusResponse": {
        "type": "object",
        "properties": {
          "status": {
            "type": "string",
            "enum": [
              "pending",
              "running",
              "complete",
              "failed",
              "canceled"
            ]
          },
          "createdAt": {
            "type": "string",
            "format": "date-time"
          },
          "startedAt": {
            "type": "string",
            "format": "date-time"
          },
          "total": {
            "type": "integer",
            "format": "int64"
          },
          "completed": {
            "type": "integer",
            "format": "int64"
          },
          "stats": {
            "$ref": "#/components/schemas/ArchiveStats"
          },
          "error": {
            "type": "string",
            "description": "Task or pipeline error message."
          },
          "finishedAt": {
            "type": "string",
            "format": "date-time",
            "description": "Time of completion, failure or cancellation."
          },
          "lastUpdatedAt": {
            "type": "string",
            "format": "date-time"
          },
          "stale": {
            "type": "boolean",
            "description": "Unfinished persisted job with no heartbeat for more than two minutes; does not prove failure."
          }
        }
      },
      "ArchiveStats": {
        "type": "object",
        "properties": {
          "scanned": {
            "type": "integer",
            "format": "int64"
          },
          "processed": {
            "type": "integer",
            "format": "int64"
          },
          "pushed": {
            "type": "integer",
            "format": "int64"
          },
          "failed": {
            "type": "integer",
            "format": "int64"
          },
          "skipped": {
            "type": "integer",
            "description": "Files excluded from upload"
          },
          "deleted": {
            "type": "integer",
            "description": "Expired excluded local files removed"
          },
          "scanErrors": {
            "type": "integer",
            "format": "int64"
          },
          "reclaim": {
            "$ref": "#/components/schemas/ReclaimStats"
          }
        }
      },
      "ResponseEnvelope": {
        "type": "object",
        "properties": {
          "code": {
            "type": "string",
            "example": "OK"
          },
          "data": {}
        }
      },
      "ProblemDetails": {
        "type": "object",
        "description": "RFC 9457 Problem Details error response",
        "properties": {
          "type": {
            "type": "string"
          },
          "title": {
            "type": "string"
          },
          "status": {
            "type": "integer"
          },
          "detail": {
            "type": "string"
          },
          "instance": {
            "type": "string"
          },
          "code": {
            "type": "string"
          }
        }
      },
      "ReclaimStats": {
        "type": "object",
        "description": "Reclaim is independent of archival success. Issues contain at most 32 changed, canceled or failed results.",
        "properties": {
          "deleted": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "retained": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "changed": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "missing": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "canceled": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "failed": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "omitted": {
            "type": "integer",
            "format": "int64",
            "minimum": 0
          },
          "issues": {
            "type": "array",
            "maxItems": 32,
            "items": {
              "$ref": "#/components/schemas/ReclaimIssue"
            }
          }
        }
      },
      "ReclaimIssue": {
        "type": "object",
        "properties": {
          "sourcePath": {
            "type": "string"
          },
          "objectKey": {
            "type": "string"
          },
          "phase": {
            "type": "string",
            "enum": [
              "archived",
              "excluded"
            ]
          },
          "outcome": {
            "type": "string",
            "enum": [
              "changed",
              "canceled",
              "failed"
            ]
          },
          "reason": {
            "type": "string"
          },
          "error": {
            "type": "string"
          },
          "occurredAt": {
            "type": "string",
            "format": "date-time"
          }
        }
      },
      "FileInfo": {
        "type": "object",
        "required": [
          "location",
          "machine_id",
          "source",
          "name",
          "size"
        ],
        "properties": {
          "location": {
            "type": "string",
            "enum": [
              "local",
              "archived"
            ]
          },
          "machine_id": {
            "type": "string"
          },
          "source": {
            "type": "string"
          },
          "name": {
            "type": "string"
          },
          "group": {
            "type": "string"
          },
          "size": {
            "type": "integer"
          },
          "modify_time": {
            "type": "string",
            "format": "date-time"
          },
          "birth_time": {
            "type": "integer"
          },
          "id": {
            "type": "integer",
            "description": "Archive ID; absent for live files"
          },
          "fingerprint": {
            "type": "string"
          },
          "compressed": {
            "type": "boolean",
            "description": "Archive uses Strata indexed seekable zstd"
          }
        }
      },
      "NodeWarning": {
        "type": "object",
        "properties": {
          "incomplete_file_list": { "type": "boolean" },
          "machine_id": {
            "type": "string"
          },
          "error": {
            "type": "string"
          }
        }
      },
      "TextLine": {
        "type": "object",
        "properties": {
          "line": {
            "type": "integer"
          },
          "text": {
            "type": "string"
          },
          "truncated": {
            "type": "boolean"
          }
        }
      },
      "Match": {
        "type": "object",
        "properties": {
          "line": {
            "type": "integer"
          },
          "text": {
            "type": "string"
          },
          "truncated": {
            "type": "boolean"
          },
          "before": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/TextLine"
            }
          },
          "after": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/TextLine"
            }
          }
        }
      },
      "FilesResult": {
        "type": "object",
        "properties": {
          "files": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/FileInfo"
            }
          },
          "next_cursor": {
            "type": "string"
          },
          "warnings": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/NodeWarning"
            }
          }
        }
      },
      "SearchedFile": {
        "allOf": [
          {
            "$ref": "#/components/schemas/FileInfo"
          },
          {
            "type": "object",
            "properties": {
              "matches": {
                "type": "array",
                "items": {
                  "$ref": "#/components/schemas/Match"
                }
              },
              "more_matches": {
                "type": "boolean"
              },
              "error": {
                "type": "string"
              }
            }
          }
        ]
      },
      "SearchResult": {
        "type": "object",
        "properties": {
          "window": {
            "type": "object",
            "description": "Time window searched, in Unix seconds. Continuation pages report the first page's window, which the cursor keeps even when range is a lookback.",
            "properties": {
              "start_unix": { "type": "integer", "format": "int64" },
              "end_unix": { "type": "integer", "format": "int64", "description": "Omitted when the window runs up to now" }
            }
          },
          "files": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/SearchedFile"
            }
          },
          "next_cursor": {
            "type": "string",
            "description": "Resumes exactly where the scan stopped, inside a file when needed"
          },
          "warnings": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/NodeWarning"
            }
          }
        }
      },
      "SearchRequest": {
        "type": "object",
        "properties": {
          "text": {
            "type": "string",
            "maxLength": 512
          },
          "regex": {
            "type": "string",
            "maxLength": 512
          },
          "scope": {
            "type": "string",
            "enum": [
              "all",
              "local",
              "archived"
            ],
            "default": "all"
          },
          "machine_id": {
            "type": "string"
          },
          "source": {
            "type": "string"
          },
          "group": {
            "type": "string"
          },
          "name": {
            "type": "string"
          },
          "contains": {
            "type": "string"
          },
          "pattern": {
            "type": "string",
            "maxLength": 1024,
            "description": "Regular expression on the archive's source-relative filename; when set, only archives are searched"
          },
          "fingerprint": {
            "type": "string"
          },
          "range": {
            "type": "string"
          },
          "start": {
            "type": "string"
          },
          "end": {
            "type": "string"
          },
          "start_unix": {
            "type": "integer"
          },
          "end_unix": {
            "type": "integer"
          },
          "before_lines": {
            "type": "integer",
            "minimum": 0,
            "maximum": 5
          },
          "after_lines": {
            "type": "integer",
            "minimum": 0,
            "maximum": 5
          },
          "max_matches": {
            "type": "integer",
            "minimum": 1,
            "maximum": 1000,
            "default": 1000,
            "description": "Matches returned per request across all files; scanning is bounded by match, byte, chunk, and deadline budgets, and the cursor resumes where the page stopped"
          },
          "cursor": {
            "type": "string"
          }
        },
        "description": "Supply exactly one of text or regex, and at least one file filter. Range cannot be combined with start, end, start_unix, or end_unix. When scope includes archives (all, the default, or archived), a time window start (range, start or start_unix) or a pattern is required."
      },
      "ReadResult": {
        "type": "object",
        "properties": {
          "file": {
            "$ref": "#/components/schemas/FileInfo"
          },
          "lines": {
            "type": "array",
            "items": {
              "$ref": "#/components/schemas/TextLine"
            }
          }
        }
      },
      "Node": {
        "type": "object",
        "properties": {
          "machine_id": {
            "type": "string"
          },
          "instance_id": {
            "type": "string"
          },
          "advertise_url": {
            "type": "string"
          },
          "sources": {
            "type": "array",
            "items": {
              "type": "string"
            }
          },
          "version": {
            "type": "string"
          },
          "lease_until": {
            "type": "string",
            "format": "date-time"
          },
          "updated_at": {
            "type": "string",
            "format": "date-time"
          },
          "lease_remaining_seconds": {
            "type": "integer"
          }
        }
      },
      "StatusResult": {
        "type": "object",
        "properties": {
          "job": {
            "$ref": "#/components/schemas/JobStatusResponse"
          },
          "archive": {
            "type": "object",
            "properties": {
              "file": {
                "$ref": "#/components/schemas/FileInfo"
              },
              "availability": {
                "type": "string"
              },
              "checked_at": {
                "type": "string",
                "format": "date-time"
              },
              "thaw": {
                "type": "object",
                "properties": {
                  "storageClass": {
                    "type": "string"
                  },
                  "state": {
                    "type": "string",
                    "enum": [
                      "available",
                      "archived",
                      "in-progress",
                      "restored"
                    ]
                  },
                  "expiresAt": {
                    "type": "string"
                  }
                }
              },
              "thaw_error": {
                "type": "string"
              }
            }
          }
        }
      }
    },
    "securitySchemes": {
      "bearer": {
        "type": "http",
        "scheme": "bearer",
        "description": "A server.auth.tokens value (or an MCP token on /mcp)."
      }
    }
  }
}`)
