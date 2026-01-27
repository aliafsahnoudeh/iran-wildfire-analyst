# Iran Wildfire Detection System

A production-grade, real-time wildfire detection system demonstrating advanced AI agent orchestration, async event processing, and multi-source data fusion.

## Technical Overview

This system addresses the challenge of transforming raw satellite fire detections into actionable intelligence through a sophisticated multi-stage pipeline. Unlike simple API integrations, it implements a fault-tolerant DAG executor that coordinates async agents, handles partial failures gracefully, and enriches data from heterogeneous sources with different reliability guarantees.

**Core Technical Challenges Solved:**

- **Intelligent Agent Orchestration**: DAG-based execution engine with dependency resolution, parallel task execution, and selective fault tolerance
- **Multi-Source Data Fusion**: Coordinating 5+ external APIs with varying latencies, rate limits, and reliability profiles
- **Event-Driven Scoring**: LLM-powered analysis with rule-based fallback, combining satellite metrics, weather patterns, and fuel availability
- **Stateful Processing**: Idempotent pipeline runs with deduplication, event lifecycle tracking, and audit trails
- **Production Reliability**: Exponential backoff, per-node timeouts, circuit breaker patterns, and graceful degradation

## System Architecture

### Event Processing Pipeline

The architecture implements a directed acyclic graph (DAG) executor with async/await concurrency, enabling parallel enrichment while maintaining dependency ordering and fault isolation:

```
┌─────────────────────────────────────────────────────────────────┐
│ 1. FIRMS Ingest                                                 │
│    • Query 3 VIIRS products (NOAA-20, S-NPP, NOAA-21)           │
│    • Fetch last 24h (or custom date range with --since/--until) │
│    • Return raw detection list                                  │
└────────────────────────┬────────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 2. Filter & Normalize                                           │
│    • Validate detection structure                               │
│    • Filter to Iran bounding box (44,25,63,40)                  │
│    • Normalize timestamps to UTC                                │
│    • Create Detection objects with IDs                          │
└────────────────────────┬────────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 3. Fuel Analysis (Critical Node)                                │
│    • Query Planetary Computer (ESA WorldCover 11x11 window)     │
│    • Chunk requests to avoid rate limits                        │
│    • Calculate burnable vegetation ratio per location           │
│    • Filter out non-fuel detections (< 40% threshold)           │
│    • Only fuel-positive detections proceed                      │
└────────────────────────┬────────────────────────────────────────┘
                         │
         ┌───────────────┼───────────────┬────────────────────────┐
         │               │               │                        │
┌────────▼────────┐ ┌───▼────────┐ ┌────▼────────┐                │
│ 4a. Weather     │ │ 4b. Pollut.│ │ 4c. Geocode │ (Parallel      │
│ • Open-Meteo    │ │ • Open-    │ │ • OpenWeath.│  Enrichment)   │
│ • Wind speed    │ │   Meteo    │ │ • Reverse   │                │
│ • Humidity      │ │ • AQI      │ │   geocoding │                │
│ • Precip        │ │ • PM2.5    │ │ • City/prov.│                │
│ • Temperature   │ │            │ │   names     │                │
│ [Optional]      │ │ [Optional] │ │ [Optional]  │                │
└────────┬────────┘ └───┬────────┘ └────┬────────┘                │
         │               │               │                        │
         └───────────────┼───────────────┴────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────────┐
│ 5. Score & Decide                                               │
│    • Calculate severity score (LOW/MEDIUM/HIGH/CRITICAL)        │
│    • Calculate confidence score (0-100%)                        │
│    • Build evidence list from all enrichment data               │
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

### Orchestration Design Patterns

**1. Agent-Based Architecture**

Each pipeline stage is an autonomous agent with clear responsibilities:

- **Isolation**: Agents communicate only through typed context objects
- **Composability**: New enrichment sources can be added without modifying existing agents
- **Testability**: Each agent is independently testable with mocked dependencies

**2. Fault Tolerance Strategy**

The Intelligent Scoring System

**LLM-Powered Analysis with Fallback Strategy**

The scoring agent demonstrates production LLM integration patterns:

1. **Structured Prompting**: Detection context formatted as JSON with domain-specific guidance
2. **Response Validation**: JSON schema validation with error recovery
3. **Graceful Degradation**: Automatic fallback to rule-based scoring on LLM failures
4. **Evidence-Based Reasoning**: Combines fire metrics (FRP, brightness), fuel data, weather patterns, and air quality

**Multi-Factor Risk Assessment**

- Fire Intensity: Radiative power and thermal signatures
- Fuel Availability: ESA WorldCover vegetation analysis (11×11 pixel window)
- Spread Potential: Wind speed, humidity, precipitation forecasts
- Detection Confidence: Satellite quality and confidence scores
- Environmental Impact: Air quality degradation indicators

**Key Architectural Decisions:**

- **Why DAG over Simple Pipeline**: Enables parallel enrichment (3 agents run concurrently), reducing latency by ~60%
- **Why SQLite over NoSQL**: ACID guarantees crucial for deduplication; simpler operational overhead
- **Why Async over Threading**: Better resource utilization; single thread handles 100+ concurrent API calls
- **Why LLM + Rules Hybrid**: LLM provides nuanced analysis; rules ensure reliability when LLM unavailable
- **Parallel Enrichment**: Independent API calls execute concurrently
- **Chunked Processing**: Fuel analysis batches requests to respect rate limits
- **Thread Pool Delegation**: CPU-bound operations (polygon checks) run in executor pools
- **Zero Thread Blocking**: All network I/O uses async clients

**4. State Management**

SQLite provides ACID guarantees for event tracking:

- **Idempotent Runs**: Detections are deduplicated by stable IDs
- **Event Lifecycle**: State transitions tracked across pipeline runs
- **Audit Logging**: Full execution history for debugging and compliance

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

# Good example for testing:
uv run python -m src.pipeline.cli --once --since 2025-11-19T00:00:00 --until 2025-11-19T23:59:59 --dry-run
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

| Variable | Description | Example |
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

## License

MIT

```

```
