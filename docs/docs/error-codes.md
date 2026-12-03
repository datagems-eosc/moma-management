# Status & Error Codes

The MoMa Management API uses standard HTTP status codes. Every `4xx` and `5xx` response has a JSON body in the [DataGEMS common error format](https://github.com/datagems-eosc/dg-feature-tracking/issues/9).

## Error response format

```json
{
  "source": "moma-management",
  "code": "NOT_FOUND",
  "visibility": "user",
  "message": "Dataset '1b6d…' not found.",
  "correlationId": "4f0c2a…",
  "detail": "Dataset '1b6d…' not found."
}
```

| Field | Meaning |
|---|---|
| `source` | Always `moma-management` |
| `code` | Stable error code, listed below. Callers may build logic on it |
| `visibility` | `user`: `message` is written for end users and the UI may show it. `system`: for integrators and operators; the UI shows a generic message |
| `message` | Short description in English |
| `context` | Optional details, e.g. `context.errors` for invalid input: `[{"field": "body.nodes", "message": "…"}]` |
| `correlationId` | The request's `x-tracking-correlation` header (generated when absent). The full details, such as stack traces, are in the logs under this id |
| `causes` | Errors of the services MoMa called, when one of them failed (see below) |
| `detail` | The body field from before this format, kept for older clients: the same text as `message`, or FastAPI's list of field errors for `VALIDATION_ERROR` on the request |

`POST /datasets/validate` and `POST /aps/validate` also keep their `valid` and `errors` fields on `422`.

No error body contains stack traces, raw exception text, internal hosts or credentials.

## Error codes

| Code | HTTP status | Visibility | Meaning | What the caller can do |
|---|---|---|---|---|
| `VALIDATION_ERROR` | 422 | user | The request or the graph it carries is not valid: wrong field types, schema violations, unknown input nodes, semantic search without an embedder. `context.errors` lists the fields when known | Fix the request |
| `CONVERSION_ERROR` | 422 | user | The Croissant profile could not be converted to a MoMa graph | Check that the profile is complete; the logs hold the reason |
| `UNAUTHENTICATED` | 401 | user | No bearer token | Sign in and send the token |
| `INVALID_TOKEN` | 401 | user | The token is invalid or expired | Sign in again |
| `NO_PLATFORM_ROLE` | 403 | user | The token has none of the DataGEMS roles (`dg_user` or above) | Ask a platform administrator for access |
| `FORBIDDEN` | 403 | user | The caller lacks the permission on the dataset(s) involved | Ask the dataset owner for access |
| `NOT_FOUND` | 404 | user | The dataset, AP, evaluation, node, task, ML model or relationship does not exist, or is not accessible | Check the id |
| `ROUTE_NOT_FOUND` | 404 | system | No such endpoint | Check the URL and the API version |
| `METHOD_NOT_ALLOWED` | 405 | system | The endpoint does not support this HTTP method | Check the method |
| `CONFLICT` | 409 | user | The operation conflicts with stored data, e.g. deleting a dataset an AP uses, or a second relationship for the same dataset pair | Remove the conflict first |
| `PERMISSION_GATEWAY_FAILED` | 424 | system | The permission check failed because the DataGEMS gateway returned an error. `causes` holds that error | See `causes` |
| `PERMISSION_GATEWAY_UNAVAILABLE` | 502 | system | The DataGEMS gateway could not be reached | Retry later; report the `correlationId` if it persists |
| `IDENTITY_PROVIDER_UNAVAILABLE` | 502 | system | The token's signing keys could not be fetched from the identity provider (Keycloak) | Retry later; report the `correlationId` if it persists |
| `TOKEN_EXCHANGE_FAILED` | 502 | system | The token exchange with the identity provider failed (only when token exchange is enabled) | Retry later |
| `STORED_DATA_INVALID` | 500 | system | A stored graph does not match the MoMa schema | Report the `correlationId` |
| `INTERNAL_ERROR` | 500 | system | Unexpected error, e.g. the graph database failed | Report the `correlationId` |
| `HTTP_<status>` | any other | system | Another error raised by the web framework | Report the `correlationId` |

## Errors of called services

MoMa calls the DataGEMS gateway (`dg-app-api`) to check permissions. When the gateway answers with an error, MoMa returns `424 PERMISSION_GATEWAY_FAILED` and fills `causes`:

- first, the gateway's error object with its `statusCode` added and without its own `causes`;
- then the entries of the gateway's `causes`, unchanged.

The last entry is the initial cause. If the gateway's body is not a valid error object, MoMa adds a generic entry with `code: UPSTREAM_ERROR` and `visibility: system` instead of copying the body.

```json
{
  "source": "moma-management",
  "code": "PERMISSION_GATEWAY_FAILED",
  "visibility": "system",
  "message": "The permission check failed: the platform gateway returned an error.",
  "correlationId": "4f0c2a…",
  "causes": [
    {
      "statusCode": 500,
      "source": "dg-app-api",
      "code": 100,
      "visibility": "system",
      "message": "an unexpected system error occured"
    }
  ]
}
```
