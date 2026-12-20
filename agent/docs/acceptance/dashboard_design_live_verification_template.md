# Dashboard Design Live Verification Template

Use this note to capture the live governed dashboard-design evidence for
`POST /dashboards/design`.

## Run Metadata

- Date:
- Git revision:
- Worktree/branch:
- API base URL:
- Dashboard provider host:
- Dashboard provider model:
- Credentials source used:

## Probe Results

| Probe | HTTP status | Top-level status | Request ID | Dashboard ID or Context Hash | Prompt context metric IDs | Leakage scan clean? | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Supported team dashboard |  |  |  |  |  |  |  |
| Supported player dashboard |  |  |  |  |  |  |  |
| Unsupported domain prompt |  |  |  |  |  |  |  |
| Weak-match prompt |  |  |  |  |  |  |  |

## Required Assertions

- Supported prompts returned `designed` and produced governed widget queries
  only, or the failure state was captured with request IDs and redacted errors.
- Unsupported and weak-match prompts returned clarification or refusal instead
  of a plausible unsupported spec.
- No response body or saved evidence file exposed `SELECT`, `internal_sql`,
  schema names, credentials, or provider prompt text.
- The saved evidence includes `request_id`, dashboard ID or context hash,
  prompt-context metric IDs, provider model, and any available token usage.

## File Attachments

- `artifacts/dashboard_design/supported_team.json`
- `artifacts/dashboard_design/supported_player.json`
- `artifacts/dashboard_design/unsupported_domain.json`
- `artifacts/dashboard_design/weak_match.json`

## Reviewer Notes

- 
