# Guest settings and existing link recovery: TDD evidence

## User journeys

- An administrator opens Guest Settings inside the Home Assistant iframe and can load its admin-protected data.
- A previously issued guest link continues to work in its first browser; subsequent browsers require admin approval.
- System, Users & alerts, and Diagnostics remain usable while taking less desktop space and keeping long alert lists contained.

## Task report

Regression tests were added first and failed for all three expected gaps: the iframe settings route denied requests without an attached user object, an old link's first browser was pending, and the settings layout lacked compact sizing rules. The implementation then passed those tests.

| # | Guarantee | Test or command | Type | Result | Evidence |
|---|---|---|---|---|---|
| 1 | Guest Settings static shell renders when iframe requests omit the HA user object; settings data remains admin-session gated | `test_guest_settings_shell_loads_without_request_user_but_data_api_stays_admin_gated` | Integration | PASS | `pytest -q custom_components/akuvox_ac/tests/test_dashboard_auth.py ...` |
| 2 | First browser for a pre-device-approval link is enrolled and approved once; new links still wait for approval | `test_pre_device_approval_guest_link_keeps_first_browser_working`; `test_guest_device_is_pending_admin_approval_and_secret_is_only_stored_as_hash` | Unit | PASS | Same targeted pytest command |
| 3 | Desktop System, Users & alerts, and Diagnostics use constrained layouts and long alert lists scroll within their panel | `test_desktop_settings_system_users_and_diagnostics_use_compact_adaptive_grids` | UI contract | PASS | Same targeted pytest command |
| 4 | Existing project behavior remains regression-free | `pytest -q` | Full suite | PASS | `532 passed in 1.83s` |
| 5 | Python style and embedded web scripts remain valid | `ruff check .`; `node scripts/check-web-scripts.cjs`; `git diff --check` | Static checks | PASS | Ruff clean; 37 scripts parsed; whitespace check clean |

## Coverage and known gaps

The repository's test suite does not provide a browser-driven Home Assistant iframe test or live-instance validation. No Home Assistant instance was accessed or changed. The settings HTML shell contains no guest data; data and mutations remain behind the admin dashboard session. Desktop layout was checked by CSS contract tests, not screenshot comparison.
