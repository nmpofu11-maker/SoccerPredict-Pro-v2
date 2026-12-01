# SoccerPredict Pro

Primary football data comes from [SportAPI.ai](https://sportapi.ai/docs). ESPN public scoreboards are the additional source. Predictions use the built-in evidence rules, team strengths, and the online learning model. Nothing is simulated.

`node server.js` (Node 18+, no dependencies) loads `.env` and serves http://localhost:3000. Data persists in `./data/*.json`.

## Environment

| Variable | Purpose |
| --- | --- |
| `SPORTAPI_BASE` | Default `https://sportapi.ai/api` |
| `SPORTAPI_AI_KEY` | API key sent as `X-Api-Key` (required for SportAPI) |
| `SPORTAPI_AUTH_HEADER` | Default `X-Api-Key` |
| `SPORTAPI_AUTH_SCHEME` | Leave empty for an API key. Set `Bearer` only for a login token. |
| `SPORTAPI_FIXTURES_PATH` | Default `/fixtures/date` (one `GET /fixtures/date/YYYY-MM-DD` per day) |
| `SPORTAPI_MAP` | Optional JSON field-path overrides |
| `ESPN_LEAGUES` | Comma-separated ESPN soccer slugs |
| `MIN_EVIDENCE` | Qualifying results required before a prediction (default 6) |
| `LEARN_NEEDS_CORROBORATION` | `1` to learn only from fixtures confirmed by more than one source |
| `AUTO_CYCLE_MIN` | Optional minutes between automatic ingest, settle, learn, and predict |
| `PORT` | Default 3000 |

Open Operations and choose **Ingest** or **Run full cycle**. The sources table shows how many fixtures are actually stored for SportAPI.ai and for ESPN.

Do not commit `.env`.
