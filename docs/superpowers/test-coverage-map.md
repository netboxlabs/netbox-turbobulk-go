# Python-to-Go test coverage map

Every one of the 34 test cases in the Python client's `tests/test_client.py`
(9 classes) mapped to the Go test that covers it. Produced during Task 25 of the
port so the "no behavior lost" claim is auditable rather than asserted.

Line numbers are as of the final port commit; the test names are the durable
reference.

## Summary

| | Count |
|---|---|
| Python test cases | 34 |
| Covered by a Go test | 34 |
| Uncovered | 0 |
| Go test functions in the library | 94 |
| Go test cases including subtests | 134 |

The Go suite is larger because the port covers surface the Python suite never
touched — see [Coverage beyond parity](#coverage-beyond-parity).

## TestClientInitialization (5 cases)

| Python case | Go test |
|---|---|
| `test_init_with_explicit_args` | `TestNewWithExplicitArgs` (client_test.go:13) |
| `test_init_strips_trailing_slash` | `TestNewStripsTrailingSlash` (client_test.go:26) |
| `test_init_from_env_vars` | `TestNewFromEnvVars` (client_test.go:36) |
| `test_init_missing_url_raises` | `TestNewMissingURLFails` (client_test.go:65) |
| `test_init_missing_token_raises` | `TestNewMissingTokenFails` (client_test.go:81) |

## TestGetTemplate (5 cases)

| Python case | Go test |
|---|---|
| `test_get_template_returns_required_fields_only` | `TestTemplateReturnsRequiredFieldsOnly` (models_test.go:31) |
| `test_get_template_with_include_optional` | `TestTemplateWithOptionalFields` (models_test.go:55) |
| `test_get_template_fk_uses_id_suffix` | `TestTemplateForeignKeyGetsIDSuffix` (models_test.go:70) |
| `test_get_template_skips_primary_key` | `TestTemplateReturnsRequiredFieldsOnly` and `TestTemplateWithOptionalFields` — both assert `id` is absent, covering the skip with and without optional fields |
| `test_get_template_generates_correct_defaults_by_type` | `TestTemplateDefaultsByFieldType` (models_test.go:95) |

## TestValidate (2 cases)

| Python case | Go test |
|---|---|
| `test_validate_calls_load_with_dry_run_true` | `TestValidateForcesDryRun` (load_test.go:341) |
| `test_validate_passes_all_parameters` | `TestValidateForcesDryRun` — the same test passes `WithMode("upsert")` and `WithConflictFields("name","site")` and asserts both reach the wire alongside `dry_run=true` |

The Python test mocked `client.load` and inspected the kwargs it received. The
Go test asserts against the actual multipart form, which is strictly stronger:
it would catch an option that reached `Load` but failed to be serialized.

## TestLoadDryRun (3 cases)

| Python case | Go test |
|---|---|
| `test_load_sends_dry_run_parameter_in_form_data` | `TestLoadDryRunSetsFieldAndLabel` (load_test.go:318) |
| `test_load_dry_run_false_by_default` | `TestLoadSendsDefaultFormFields` (load_test.go:80) — asserts `dry_run` is absent, not `false`; the Go client omits the field rather than sending a default |
| `test_load_dry_run_operation_label` | `TestLoadDryRunSetsFieldAndLabel` — same test asserts the operation label |

## TestDeleteDryRun (2 cases)

| Python case | Go test |
|---|---|
| `test_delete_sends_dry_run_parameter_in_form_data` | `TestDeleteDryRun` (load_test.go:396) |
| `test_delete_dry_run_false_by_default` | `TestDeleteSendsDefaultsAndKeyFields` (load_test.go:366) — asserts `dry_run` absent |

## TestAuthErrorHandling (5 cases)

| Python case | Go test |
|---|---|
| `test_403_with_non_nbt_token_includes_hint` | `TestAuthError403WithNonNBTTokenIncludesHint` (client_test.go:132) |
| `test_403_with_nbt_token_no_hint` | `TestAuthError403WithNBTTokenHasNoHint` (client_test.go:152) |
| `test_401_with_non_nbt_token_includes_hint` | `TestAuthError401WithNonNBTTokenIncludesHint` (client_test.go:173) |
| `test_403_writes_disabled_raises_turbobulk_error` | `TestWritesDisabledIsNotAnAuthError` (client_test.go:186) |
| `test_non_auth_error_raises_http_error` | `TestNonAuthErrorIsHTTPError` (client_test.go:210) |

## TestDownloadHandling (6 cases)

| Python case | Go test |
|---|---|
| `test_download_handles_302_redirect` | `TestDownloadFollowsRedirectWithoutAuthHeader` (export_test.go:223) |
| `test_download_redirect_no_auth_headers` | `TestDownloadFollowsRedirectWithoutAuthHeader` — the same test asserts the presigned leg carries no `Authorization` header |
| `test_download_200_binary_writes_directly` | `TestDownloadDirect200WritesFile` (export_test.go:256) |
| `test_download_streams_to_disk` | `TestDownloadDirect200WritesFile` and `TestExportCacheHitDownloadsFile` (export_test.go:72) — see note below |
| `test_download_error_raises` | `TestDownloadErrorPropagates` (export_test.go:291) |
| `test_download_relative_url_prepends_base` | `TestDownloadRelativeURLPrependsBaseURL` (export_test.go:273) |

Note on `test_download_streams_to_disk`: the Python test asserted an
implementation detail — that `iter_content(chunk_size=8192)` was called rather
than `response.content`. It existed to prevent someone loading a multi-gigabyte
export into memory. Go's equivalent is `io.Copy` from the response body to the
file, which streams by construction and has no whole-body alternative to guard
against; there is no mock-level assertion to port. The observable behavior the
Python test also checked — that the bytes arrive on disk intact — is covered by
the two tests above.

## TestLoadListSerialization (3 cases)

| Python case | Go test |
|---|---|
| `test_load_sends_conflict_fields_as_repeated_keys` | `TestLoadConflictFieldsAreRepeatedOnTheWire` (load_test.go:126), plus `TestConflictFieldsAreRepeatedNotJoined` (options_test.go:48) at the option layer |
| `test_load_sends_conflict_constraint` | `TestLoadConflictConstraint` (load_test.go:151) |
| `test_delete_sends_key_fields_as_repeated_keys` | `TestDeleteSendsDefaultsAndKeyFields` (load_test.go:366), plus `TestKeyFieldsAreRepeatedNotJoined` (options_test.go:63) |

These guard the one serialization mistake that silently corrupts a request:
joining a list into `"a,b"` instead of sending `a` and `b` as repeated form keys.

## TestLoadApplySaveHooks (3 cases)

| Python case | Go test |
|---|---|
| `test_apply_save_hooks_true` | `TestLoadApplySaveHooks/true` (load_test.go:169) |
| `test_apply_save_hooks_false` | `TestLoadApplySaveHooks/false` |
| `test_apply_save_hooks_none_omitted` | `TestLoadApplySaveHooks/omitted`, plus `TestLoadSendsDefaultFormFields` |

This is the tri-state the Go API expresses by option presence rather than by a
`*bool`: `None` becomes "do not call the option," and the test asserts the field
is absent from the form entirely.

## Coverage beyond parity

Surface the Python suite did not test, added during the port:

- **Token-scheme selection** — `TestAuthHeaderForV2Token`, `TestAuthHeaderForV1Token`.
- **Explicit args beat environment variables** — `TestNewExplicitArgsBeatEnvVars`.
- **The `dispatch_events` tri-state** — `TestDispatchEventsTriState`, covering
  true/false/omitted across both `Load` and `Delete`. The Python suite tested
  this pattern for `apply_save_hooks` only.
- **Job polling and progress** — the whole of `jobs_test.go`, including the
  three-tier failure-message precedence, poll timeout, and context cancellation.
- **Error hierarchy** — `errors_test.go`: sentinel unwrapping, `errors.As` for
  each concrete type, and rune-aware body truncation.
- **Export cache semantics** — 304 handling, cache hit vs. miss, download-URL
  precedence, and that `CheckExportCache` never downloads.
- **REST pagination** — `RESTGetAll` terminating on constant and alternating
  offset cycles, not truncating a long ascending sequence, and not mutating the
  caller's params map.
- **Response decoding** — `types_test.go`: unknown fields preserved via `Raw`,
  null timestamps, and the dry-run and structured-error payload shapes.
- **Compile-time option restriction** — verified during Task 3 by confirming 12
  invalid option/call-type pairings are rejected by the compiler. Not
  expressible as a runtime test.

## What is not covered by tests

The 14 example programs are verified by compilation, `go vet`, `staticcheck`,
and review only. No live NetBox instance was available during the port, so no
example has been executed end to end against a real server. The
`examples/internal` packages (`jsonlutil`, `parquetutil`, `topology`, `runner`)
do have unit tests; the example `main` packages do not.
