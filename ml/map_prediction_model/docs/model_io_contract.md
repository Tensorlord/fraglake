# Model I/O Contract

This document defines the production request and response contract for
`predict_match_maps.py` inference. Production inference is v2-only and uses
MLflow registry model versions as the source of truth.

## Active Endpoint Modes

- `POST /predict/team-pick/unordered-v2` uses `team_pick_unordered_v2`.
- `POST /predict/team-pick/ordered-v2` uses `team_pick_ordered_v2` and requires `starting_team`.
- `POST /predict/leftover-v2` uses `leftover_v2`.
- CLI parity:
  - `--inference-mode team_pick_unordered_v2`
  - `--inference-mode team_pick_ordered_v2 --starting-team <team_x|team_y>`
  - `--inference-mode leftover_v2`
- Scope guard:
  - v2 contracts are pre-veto only
  - they do not expose prefix-conditioned or partial-veto inference

## Retirement Note

The `occurrence`, `decider`, and `ordered_matrix` families were retired after
v2 readiness gates and registry evidence passed for all active targets. During
the compatibility window, retired HTTP or CLI surfaces return typed
`model_family_retired` errors and direct callers to the v2 routes or modes
above. Retired schemas are historical compatibility material only, not active
production contracts.

## V2 CLI Contracts

### Team-Pick Unordered V2

- Mode: `--inference-mode team_pick_unordered_v2`
- Request: base request schema using API payload fields `team_x_hltv_id`, `team_y_hltv_id`, and `best_of`
- Experiment-ready minimum contract remains symmetric `team1_hltv_id`, `team2_hltv_id`, and `best_of`; the service payload maps those roles onto `team_x_hltv_id` and `team_y_hltv_id`
- `match_format` is optional and may be omitted from the request payload
- `best_of=1` returns a typed `not_applicable` payload instead of forcing a prediction
- Response rows are keyed by `(team_role, candidate_map)` and include `team_role`, `candidate_map`, `probability`, and `rank`
- Rank is deterministic within each `team_role`, with ties broken by ascending `candidate_map`

### Team-Pick Ordered V2

- Mode: `--inference-mode team_pick_ordered_v2`
- Request: ordered v2 request schema, including required `starting_team`
- Experiment-ready minimum contract remains symmetric `team1_hltv_id`, `team2_hltv_id`, and `best_of`; the service payload uses `team_x_hltv_id` and `team_y_hltv_id`
- `match_format` is optional and may be omitted from the request payload
- `best_of=1` returns a typed `not_applicable` payload instead of forcing a prediction
- Response rows are keyed by `(team_role, candidate_map)` and include `team_role`, `candidate_map`, `probability`, and `rank`
- Probabilities are normalized separately within each `team_role`
- Response invariants include per-team probability sums and the deterministic rank tie-break

### Leftover V2

- Mode: `--inference-mode leftover_v2`
- Request: base request schema using API payload fields `team_x_hltv_id`, `team_y_hltv_id`, and `best_of`
- Experiment-ready minimum contract remains symmetric `team1_hltv_id`, `team2_hltv_id`, and `best_of`; the service payload maps those roles onto `team_x_hltv_id` and `team_y_hltv_id`
- `match_format` is optional and may be omitted from the request payload
- `starting_team` is not required
- Response rows include `candidate_map`, `probability`, and `rank`
- Probabilities sum to `1.0` within tolerance `1e-6`

## Request Schema

```json
{
  "type": "object",
  "required": [
    "match_datetime",
    "best_of",
    "team_x_hltv_id",
    "team_y_hltv_id"
  ],
  "additionalProperties": false,
  "properties": {
    "match_datetime": {"type": "string", "minLength": 1},
    "best_of": {"type": "integer", "enum": [1, 3, 5]},
    "match_format": {"type": "string", "minLength": 1},
    "team_x_hltv_id": {"type": "integer", "minimum": 1},
    "team_y_hltv_id": {"type": "integer", "minimum": 1}
  }
}
```

Request constraints:

- `match_datetime` must be parseable ISO-8601 datetime.
- `team_x_hltv_id` and `team_y_hltv_id` must be different.

## Ordered V2 Request Schema

```json
{
  "type": "object",
  "required": [
    "match_datetime",
    "best_of",
    "team_x_hltv_id",
    "team_y_hltv_id",
    "starting_team"
  ],
  "additionalProperties": false,
  "properties": {
    "match_datetime": {"type": "string", "minLength": 1},
    "best_of": {"type": "integer", "enum": [1, 3, 5]},
    "match_format": {"type": "string", "minLength": 1},
    "team_x_hltv_id": {"type": "integer", "minimum": 1},
    "team_y_hltv_id": {"type": "integer", "minimum": 1},
    "starting_team": {"type": "string", "enum": ["team_x", "team_y"]}
  }
}
```

Ordered v2 request constraints:

- `starting_team` is required and must be one of `team_x` or `team_y`.
- All base request constraints remain unchanged.

## V2 Response Shapes

### Team-Pick Unordered V2 Response

```json
{
  "type": "object",
  "required": ["request", "predictions", "invariants"],
  "additionalProperties": false,
  "properties": {
    "request": "<request schema>",
    "predictions": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "required": ["team_role", "candidate_map", "probability", "rank"],
        "additionalProperties": false,
        "properties": {
          "team_role": {"type": "string", "enum": ["team_x", "team_y"]},
          "candidate_map": {"type": "string", "minLength": 1},
          "probability": {"type": "number", "minimum": 0, "maximum": 1},
          "rank": {"type": "integer", "minimum": 1}
        }
      }
    },
    "invariants": {
      "type": "object",
      "required": ["rank_tie_break"],
      "additionalProperties": false,
      "properties": {
        "rank_tie_break": {
          "type": "string",
          "enum": ["candidate_map_ascending_within_team_role"]
        }
      }
    }
  }
}
```

### Team-Pick Ordered V2 Response

```json
{
  "type": "object",
  "required": ["request", "predictions", "invariants"],
  "additionalProperties": false,
  "properties": {
    "request": "<ordered v2 request schema>",
    "predictions": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "required": ["team_role", "candidate_map", "probability", "rank"],
        "additionalProperties": false,
        "properties": {
          "team_role": {"type": "string", "enum": ["team_x", "team_y"]},
          "candidate_map": {"type": "string", "minLength": 1},
          "probability": {"type": "number", "minimum": 0, "maximum": 1},
          "rank": {"type": "integer", "minimum": 1}
        }
      }
    },
    "invariants": {
      "type": "object",
      "required": ["team_probability_sums", "team_probability_sum_tolerance", "rank_tie_break"],
      "additionalProperties": false,
      "properties": {
        "team_probability_sums": {
          "type": "array",
          "minItems": 1,
          "items": {
            "type": "object",
            "required": ["team_role", "probability_sum"],
            "additionalProperties": false,
            "properties": {
              "team_role": {"type": "string", "enum": ["team_x", "team_y"]},
              "probability_sum": {"type": "number", "minimum": 0, "maximum": 1}
            }
          }
        },
        "team_probability_sum_tolerance": {"type": "number", "minimum": 0},
        "rank_tie_break": {
          "type": "string",
          "enum": ["candidate_map_ascending_within_team_role"]
        }
      }
    }
  }
}
```

### Leftover V2 Response

```json
{
  "type": "object",
  "required": ["request", "predictions", "invariants"],
  "additionalProperties": false,
  "properties": {
    "request": "<request schema>",
    "predictions": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "required": ["candidate_map", "probability", "rank"],
        "additionalProperties": false,
        "properties": {
          "candidate_map": {"type": "string", "minLength": 1},
          "probability": {"type": "number", "minimum": 0, "maximum": 1},
          "rank": {"type": "integer", "minimum": 1}
        }
      }
    },
    "invariants": {
      "type": "object",
      "required": ["probability_sum", "probability_sum_tolerance", "rank_tie_break"],
      "additionalProperties": false,
      "properties": {
        "probability_sum": {"type": "number", "minimum": 0, "maximum": 1},
        "probability_sum_tolerance": {"type": "number", "minimum": 0},
        "rank_tie_break": {"type": "string", "enum": ["candidate_map_ascending"]}
      }
    }
  }
}
```

## Endpoint Payload Examples

`POST /predict/team-pick/ordered-v2` request:

```json
{
  "match_datetime": "2026-03-01 18:00:00",
  "best_of": 3,
  "match_format": "Online",
  "team_x_hltv_id": 6665,
  "team_y_hltv_id": 4608,
  "starting_team": "team_x"
}
```

`POST /predict/leftover-v2` request:

```json
{
  "match_datetime": "2026-03-01 18:00:00",
  "best_of": 3,
  "match_format": "Online",
  "team_x_hltv_id": 6665,
  "team_y_hltv_id": 4608
}
```

Full active examples are maintained in `map_prediction_model/docs/model_io_examples.json`.

## Error Model

Invalid request/response payloads use stable typed errors:

```json
{
  "error": {
    "code": "invalid_input|invalid_output|model_family_retired",
    "message": "Human-readable message",
    "field": "optional.field.path",
    "details": {"optional": "structured metadata"}
  }
}
```

Exit behavior:

- Contract validation failures exit with status code `2`.
- Retired-family compatibility calls fail before model loading and report `model_family_retired`.
