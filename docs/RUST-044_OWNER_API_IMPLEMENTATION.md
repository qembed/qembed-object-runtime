# RUST-044 Owner API — implementation increments

The Owner API is delivered in bounded increments. Each increment remains part of RUST-044; none authorizes starting RUST-045.

## Approved HTTP authentication contract (2026-11-20)

- Owner credentials are sent as `Authorization: Bearer <owner-token>`.
- The tenant selector is sent as `X-Tenant-ID: <tenant-uuid>`.
- The tenant header is untrusted input used only to scope the credential lookup. It is never converted directly into a Principal or Scope.
- The trusted Owner Scope is created only after the persisted credential has been verified by `OwnerAuthenticator` and `authenticate_owner`.
- Invalid credentials and non-owner identities produce the same public 401 response. Database failures produce a generic 500 response; internal diagnostics are never returned.

## Increment A — authenticated invocation inspection

- Route: `GET /owner/invocations/{invocation_id}`.
- Authentication: the contract above.
- Query: tenant-scoped `InvocationQueryService` backed by `PgInvocationQueryStore`.
- Missing and cross-tenant invocation IDs both produce the same 404 response.
- The existing minimized `InvocationResponse` projection is retained; internal IDs, provider details, lease state, and raw diagnostics are not exposed.
- Transport validates headers and path syntax only. Runtime query service owns the use case; Store owns tenant-scoped SQL.

## Increment B — authenticated object creation

- Route: `POST /owner/objects`.
- Request body: empty; client-supplied object IDs and tenant identity are not accepted.
- Authentication: the approved Bearer token + `X-Tenant-ID` contract above. The tenant header is only an untrusted credential-lookup selector.
- The runtime `ObjectCreationService` generates the `ObjectId` and constructs a new Draft aggregate using the authenticated Scope's tenant.
- The Store persists the Draft object through its tenant-scoped transaction; the API handler does not access Store or SQLx.
- Response: `201 Created` with only `object_id` and `state: "draft"`.
- PostgreSQL API integration coverage verifies valid Owner creation, missing credentials, tenant/token mismatch, rejection of client-supplied body data, and persisted Draft state.

## Increment C — authenticated Draft version and snapshot creation

- Route: `POST /owner/objects/{object_id}/versions`.
- Request: `schema_version` is a positive PostgreSQL-INT-compatible integer; `config` is any valid JSON value.
- The original request is checked by both the DTO deserializer and the duplicate-key-rejecting JCS parser. This preserves integer-only DTO semantics while rejecting duplicate keys anywhere in the envelope. Duplicate keys, malformed JSON, unknown envelope fields, and invalid schema versions return 400.
- The `config` value is canonicalized to RFC 8785 bytes. Those exact bytes are the immutable snapshot source of truth and the basis of SHA-256 content identity.
- The runtime use case constructs a Draft version/snapshot pair. The Store allocates `version_number` while holding the object row lock and commits version + snapshot atomically.
- The endpoint deliberately does not run semantic validation or create validation evidence. A semantically incomplete but valid JSON config may be saved as Draft; publication remains blocked until trusted validation succeeds.
- Exact canonical content already present for the same tenant/object returns `200 OK` with `outcome: "identical_content"` and the existing IDs. New content returns `201 Created` with `outcome: "created"`.
- A missing or cross-tenant object returns the same 404. Invalid credentials remain generic 401; Store failures fail closed as generic 500.
- `schema_version` is the snapshot's schema identifier, not `object_versions.version_number`. No Schema v1 completeness or unknown-field policy is inferred.
- PostgreSQL API integration coverage verifies persisted Draft state, exact canonical bytes, deduplication, cross-tenant denial, tenant/token mismatch, and duplicate-key rejection.

## Increment D — authenticated trusted publication

- Route: `POST /owner/objects/{object_id}/versions/{version_id}/publish`.
- Request body: empty. The caller cannot submit validation results, snapshot IDs, hashes, validator versions, or lifecycle states.
- The composition root authenticates the Owner and invokes the runtime `ObjectPublicationService`. The HTTP handler performs only path/header/body validation and response mapping.
- The Store loads the exact persisted Draft snapshot and captures the current published-version pointer. The bounded `ObjectValidator::validate_with_report()` runs outside a database transaction and returns opaque evidence bound to tenant, object, version, snapshot, content hash, and validator version.
- First publication: the runtime starts the trusted validation transition; a rejected validation returns the object from `Validating` to `Draft`. Successful evidence is passed to the Store for atomic publication.
- Replacement: the existing `Active` or `Suspended` lifecycle state remains unchanged during validation. The captured current pointer is passed to `publish_version()`; PostgreSQL rechecks it under the object lock and rejects a stale pointer.
- The Store verifies the evidence against the persisted immutable snapshot and atomically updates version status, object pointer/state, event, and outbox.
- Success returns `200 OK` with the published version/snapshot IDs, validator version, and explicit validation coverage report. A semantic rejection returns `422`; a lifecycle or stale-pointer conflict returns `409`; missing/cross-tenant resources return the same `404`.
- Validation remains deliberately bounded to the positive integer `limits.max_tokens_per_invocation` invariant. Other semantic areas remain explicitly `not_validated`; publication does not imply complete M0 schema validation.
- PostgreSQL API integration coverage verifies first publication, replacement/supersession, validation rejection, tenant isolation, and persisted state.

## Completion status

The core RUST-044 Owner API walking-skeleton routes are implemented:

- Increment A: authenticated invocation inspection.
- Increment B: authenticated object creation.
- Increment C: authenticated Draft version/snapshot creation with canonical-content deduplication.
- Increment D: trusted publication with Store-verified validation evidence and expected-pointer concurrency protection.
- Invocation start: POST /owner/objects/{object_id}/invocations delegates to the existing atomic begin-invocation use case.
- Invocation inspection: GET /owner/invocations/{invocation_id} returns the minimized tenant-scoped projection.

The current PostgreSQL-backed API tests cover the route sequence and its key boundaries:

- owner_create_object.rs — authenticated creation and rejection of client-supplied data.
- owner_create_version.rs — canonical Draft persistence, identical-content reuse, malformed input and tenant isolation.
- owner_publish_version.rs — first publication, replacement, validation rejection and tenant isolation.
- owner_invoke.rs::owner_invoke_pins_published_snapshot_and_replays_idempotently — invocation, idempotent replay, inspection, cross-tenant indistinguishability and publication/invocation race.

The repeated invocation bullet from the earlier status list has been removed. This record remains an implementation-history document; the normative authentication, publication, idempotency and transaction contracts remain in their dedicated documents.