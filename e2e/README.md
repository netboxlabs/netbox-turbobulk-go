# End-to-end suite

These tests run the client against a real NetBox with the TurboBulk plugin.
They are excluded from normal builds by the `e2e` build tag.

```bash
# Minimal: one superuser token with write access.
NETBOX_URL=http://localhost:8000 NETBOX_TOKEN=nbt_... go test -tags e2e -count=1 -v ./e2e/

# Full: a credentials file unlocks the auth tests.
TURBOBULK_E2E_CREDS=creds.json go test -tags e2e -count=1 -timeout 30m -v ./e2e/
```

`creds.json`:

```json
{
  "url": "http://localhost:8000",
  "token_v2": "nbt_<key>.<secret>",           // superuser, write-enabled
  "token_v2_readonly": "nbt_<key>.<secret>",  // superuser, write_enabled=false
  "token_v1": "<40 hex chars>",               // legacy token for the same user
  "token_limited": "nbt_<key>.<secret>"       // see "limited user" below
}
```

Set `TURBOBULK_E2E_REQUIRE=1` to fail instead of skip when no target is
configured (CI).

## What the target needs

- TurboBulk with `enable_writes: True` and an RQ worker running.
- Optional: netbox-branching, for `TestBranchScopedOperations` (skips otherwise).
- Optional: the **limited user** for `TestConstrainedUserPermissions`: a
  non-superuser whose token is `token_limited`, with an ObjectPermission granting
  `view` on `dcim.site` and another granting `add`/`change`/`delete` on
  `dcim.site` with the constraint `{"name__startswith": "tbgo-scope-"}`.

Every object the suite creates is named `tbgo-<run id>-…` and removed through
the REST API when the test (and the run) ends. A tag `tbgo-e2e` and a text
custom field `tbgo_source` on `dcim.site` are created once and kept.

## Minting credentials on a local NetBox

```python
# python netbox/manage.py shell
from users.models import Token, User, ObjectPermission
from django.contrib.contenttypes.models import ContentType
from dcim.models import Site

su, _ = User.objects.get_or_create(username="tbgo-e2e", defaults={"is_superuser": True, "is_active": True})
t = Token(user=su, write_enabled=True); t.save(); print("token_v2", f"nbt_{t.key}.{t.token}")
ro = Token(user=su, write_enabled=False); ro.save(); print("token_v2_readonly", f"nbt_{ro.key}.{ro.token}")
v1 = Token(user=su, version=1, write_enabled=True); v1.save(); print("token_v1", v1.token)

lim, _ = User.objects.get_or_create(username="tbgo-limited", defaults={"is_active": True})
ct = ContentType.objects.get_for_model(Site)
view = ObjectPermission.objects.create(name="tbgo-site-view", actions=["view"]); view.object_types.add(ct); view.users.add(lim)
scoped = ObjectPermission.objects.create(name="tbgo-site-write-scoped", actions=["add", "change", "delete"],
                                         constraints={"name__startswith": "tbgo-scope-"}); scoped.object_types.add(ct); scoped.users.add(lim)
tl = Token(user=lim, write_enabled=True); tl.save(); print("token_limited", f"nbt_{tl.key}.{tl.token}")
```

(`API_TOKEN_PEPPERS` must be configured for v2 tokens.)

## Coverage

| File | Covers |
|---|---|
| `models_e2e_test.go` | Model catalog flags, schema details, template round trip, unknown/private models |
| `load_e2e_test.go` | Insert with tags and custom fields, upsert by pk / natural key / named constraint, duplicate errors, dry runs, IPAM pre-validation rules, validation modes, reader and Parquet uploads, malformed files, request rejections, changelog/event switches, post-hooks and save hooks, NoWait + WaitForJob + GetJob |
| `delete_e2e_test.go` | Delete by pk and key fields, dry run, nullable-FK cascade, protected references, key-less files |
| `export_e2e_test.go` | Round trip with filters/fields, cache hit, conditional 304, cache probe, force refresh, tags/custom fields, Parquet, manual job flow, downloads, edge cases |
| `auth_e2e_test.go` | v1 and v2 tokens, invalid tokens, read-only tokens, constrained ObjectPermissions |
| `jobs_rest_e2e_test.go` | GetJob errors, WaitForJob timeout and cancellation, REST helpers and pagination, ObjectTypeID |
| `branch_e2e_test.go` | Branch-scoped load, export and delete with netbox-branching |

Tests that depend on behaviour the target server version does not yet provide
skip or log with an explanation of what was observed.
