# Iran Wildfire Detection System

Wildfire detection pipeline for Iran using NASA FIRMS satellite data, multi-source enrichment, and Telegram alerts.

## Features

- **Fire Detection**: NASA FIRMS NRT data (VIIRS NOAA-20, S-NPP, NOAA-21)
- **Enrichment**: Fuel analysis (ESA WorldCover), weather forecasts (Open-Meteo), geocoding (OpenWeatherMap)
- **Scoring**: Evidence-based severity and confidence assessment
- **Alerts**: Telegram notifications with optional LLM-generated summaries
- **Orchestration**: Async DAG pipeline with retries, timeouts, and parallel execution
- **Persistence**: SQLite state tracking and JSON audit logs

## Architecture

### Pipeline Flow

The system uses a DAG-based architecture with async execution, parallel enrichment, and fault tolerance:

```
┌─────────────────────────────────────────────────────────────────┐
│ 1. FIRMS Ingest                                                 │
│    • Query 3 VIIRS products (NOAA-20, S-NPP, NOAA-21)          │
│    • Fetch last 24h (or custom date range with --since/--until)│
│    • Return raw detection list                                  │
└────────────────────────┬────────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 2. Filter & Normalize                                           │
│    • Validate detection structure                               │
│    • Filter to Iran bounding box (44,25,63,40)                 │
│    • Normalize timestamps to UTC                                │
│    • Create Detection objects with IDs                          │
└────────────────────────┬────────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 3. Fuel Analysis (Critical Node)                                │
│    • Query Planetary Computer (ESA WorldCover 11x11 window)    │
│    • Chunk requests to avoid rate limits                        │
│    • Calculate burnable vegetation ratio per location           │
│    • Filter out non-fuel detections (< 40% threshold)           │
│    • Only fuel-positive detections proceed                      │
└────────────────────────┬────────────────────────────────────────┘
                         │
         ┌───────────────┼───────────────┬────────────────────────┐
         │               │               │                        │
┌────────▼────────┐ ┌───▼────────┐ ┌────▼────────┐              │
│ 4a. Weather     │ │ 4b. Pollut.│ │ 4c. Geocode │ (Parallel    │
│ • Open-Meteo    │ │ • Open-    │ │ • OpenWeath.│  Enrichment) │
│ • Wind speed    │ │   Meteo    │ │ • Reverse   │              │
│ • Humidity      │ │ • AQI      │ │   geocoding │              │
│ • Precip        │ │ • PM2.5    │ │ • City/prov.│              │
│ • Temperature   │ │            │ │   names     │              │
│ [Optional]      │ │ [Optional] │ │ [Optional]  │              │
└────────┬────────┘ └───┬────────┘ └────┬────────┘              │
         │               │               │                        │
         └───────────────┼───────────────┴────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 5. Score & Decide                                               │
│    • Calculate severity score (LOW/MEDIUM/HIGH/CRITICAL)       │
│    • Calculate confidence score (0-100%)                        │
│    • Build evidence list from all enrichment data              │
│    • Determine if detection meets alert threshold               │
│    • Filter out low-priority events                             │
└────────────────────────┬────────────────────────────────────────┘
                         │
         ┌───────────────┴───────────────┐
         │                               │
┌────────▼────────┐             ┌────────▼────────┐
│ 6. Report Writer│             │ 7. Telegram     │
│ • Use Gemini AI │             │    Notifier     │
│   for analysis  │             │ • Format alert  │
│ • Generate      │             │   message       │
│   summary       │             │ • Add map link  │
│ • [Optional]    │────────────▶│ • Send to chat  │
│   Falls back to │             │ • Skip if       │
│   template      │             │   --dry-run     │
└─────────────────┘             └─────────────────┘
```

### DAG Execution Model

- **Async/Await**: All I/O operations are non-blocking
- **Parallel Execution**: Weather, pollution, and geocode agents run concurrently
- **Fault Tolerance**: 
  - Retries with exponential backoff (configurable per node)
  - Per-node timeouts to prevent hangs
  - Optional nodes can fail without stopping pipeline
- **State Management**: SQLite tracks detections and run history
- **Audit Trail**: JSON artifacts written for every run

### Data Flow

1. **FIRMS Ingest** → Raw satellite detections (lat/lon/FRP/confidence)
2. **Filter & Normalize** → Validated Detection objects
3. **Fuel Analysis** → Fuel-positive subset (burnable vegetation present)
4. **Enrichment (Parallel)** → Weather/pollution/location metadata
5. **Scoring** → Severity + confidence + evidence + alert decision
6. **Reporting** → LLM-generated summary (optional)
7. **Notification** → Telegram message with all context

## Quick Start

### Installation

```bash
cd iran-wildfire-analyst
uv sync
cp .env.example .env
# Edit .env with your API keys (see Configuration below)
```

### Usage

```bash
# Single run
uv run python -m src.pipeline.cli --once

# Continuous monitoring (every 15 minutes)
uv run python -m src.pipeline.cli --loop-seconds 900

# Backfill date range
uv run python -m src.pipeline.cli --once --since 2025-12-30T00:00:00 --until 2025-12-31T00:00:00

# Dry run (no Telegram)
uv run python -m src.pipeline.cli --once --dry-run

# Custom bounding box
uv run python -m src.pipeline.cli --once --bbox 44,25,63,40
```

## Telegram Setup

1. **Create a bot**:
   - Message [@BotFather](https://t.me/BotFather) on Telegram
   - Send `/newbot` and follow instructions
   - Copy the bot token (format: `123456789:ABCdefGHIjklMNOpqrsTUVwxyz`)

2. **Get your chat ID**:
   - Start a conversation with your bot
   - Visit: `https://api.telegram.org/bot<YOUR_BOT_TOKEN>/getUpdates`
   - Look for `"chat":{"id":123456789,...}` and copy the ID

3. **Add to `.env`**:

   ```env
   TELEGRAM_BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrsTUVwxyz
   TELEGRAM_CHAT_ID=123456789
   ```

4. **Test**:
   ```bash
   uv run python -m src.pipeline.cli --test-telegram
   ```

## Configuration

All configuration via environment variables (`.env` file):

### Required

| Variable             | Description              | Example            |
| -Configuration

Required environment variables in `.env`:

```env
# Required
FIRMS_API_KEY=your_firms_api_key
TELEGRAM_BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrsTUVwxyz
TELEGRAM_CHAT_ID=123456789

# Optional
OPENWEATHERMAP_API_KEY=your_key  # For geocoding
GEMINI_API_KEY=your_key          # For LLM reports
LOG_LEVEL=INFO
```

**Telegram Setup:**
1. Message [@BotFather](https://t.me/BotFather), send `/newbot`, copy token
2. Get chat ID from `https://api.telegram.org/bot<TOKEN>/getUpdates`
3. Test: `uv run python -m src.pipeline.cli --test-telegramry output. Example:

```
🔥 HIGH: Shiraz, Fars
🆕 Status: NEW

- `events_YYYYMMDD_HHMMSS.json`: Clustered events
- `scores_YYYYMMDD_HHMMSS.json`: Scoring results with evidence
- `run_<run_id>_YYYYMMDD_HHMMSS.json`: Full run summary

### SQLite Database

`data/wildfire_state.db` stores:

- Detections (deduplicated)
- Events (lifecycle tracking)
- Event observations (history)
- Telegram notifications (threading, throttling)
- Pipeline runs (audit log)

## Performance

- **Target latency**: < 30 seconds for typical batches
- **Concurrency**: Parallel enrichment for independent events
- **Retries**: Exponential backoff for transient failures
- **Timeouts**: Per-node timeouts to prevent hangs
- **Deduplication**: Idempotent re-runs via SQLite state

## Testing

Run unit tests:

**Telegram**: Primary alert channel with severity, location, evidence, and optional LLM analysis

**JSON artifacts** (`output/`):
- `detections_*.json`: All FIRMS detections
- `fuel_detections_*.json`: Fuel-positive detections
- `scores_*.json`: Scoring results
- `alerts_*.json`: Triggered alerts
- `run_*.json`: Execution summary

**SQLite** (`data/wildfire_state.db`): Run history and state tracking
1. Create async function in `agents.py` or `notifiers.py`:

   ```python
   async def my_agent(context: DAGContext) -> dict[str, Any]:
   Testing

```bash
uv run pytest tests/test_pipeline.py -v
```
✅ **Included**:

- NASA FIRMS (3 VIIRS products)
- Planetary Computer (ESA WorldCover)
- Open-Meteo (free weather API)
- OpenWeatherMap (optional, free tier)
- Google Gemini (optional, free tier)
- Telegram (free)

❌ **Excluded**:

- Google Earth Engine (not in MVP per requirements)
- Overpass (explicitly forbidden)

🎯 **Optimizations**:

- Async/await for all I/O
- Parallel enrichment for independent tasks
- Spatial indexing via haversine for clustering
- SQLite for lightweight state (no heavy DB)
- JProject Structure

```
src/
├── domains/              # API integrations
│   ├── nasa_firms/
│   ├── planetary_computer/
│   ├── open_meteo_forecast/
│   └── open_weather_map/
└── pipeline/             # Detection pipeline
    ├── dag.py            # Orchestrator
    ├── agents.py         # Pipeline nodes
    ├── notifiers.py      # Telegram/LLM
    ├── storage.py        # SQLite state
    └── cli.py            # Entry point
```**Telegram not working**: Test with `uv run python -m src.pipeline.cli --test-telegram`. Ensure bot token/chat ID are correct and you've messaged the bot first.

**No detections**: Verify FIRMS API key, try wider date range with `--since`

**Enrichment failures**: Weather/geocoding agents are optional (`required=False`), pipeline continues without them

## License

MIT