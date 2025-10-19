# Market Data Fan-In Service - User Interface Descriptions

## Overview
The Market Data Fan-In service provides both programmatic APIs and web-based interfaces for monitoring, configuration, and management. This document describes the user interfaces and interaction patterns.

## Web-Based Monitoring Dashboard

### 1. Main Dashboard
**Purpose**: Real-time overview of system health and performance

**Layout**:
```
┌─────────────────────────────────────────────────────────────────┐
│                    Market Data Fan-In Dashboard                │
├─────────────────────────────────────────────────────────────────┤
│  Status: 🟢 Running  |  Uptime: 2d 14h 32m  |  Version: 1.0.0  │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │   Throughput    │  │   Latency       │  │   Error Rate    │ │
│  │   245k/min      │  │   P99: 45ms     │  │   0.01%        │ │
│  │   📈 +12%       │  │   📉 -5ms       │  │   📉 -0.02%    │ │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Venue Status                             │ │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐          │ │
│  │  │ Binance │ │   OKX   │ │Coinbase │ │  Kraken │          │ │
│  │  │  🟢 45k │ │  🟢 38k │ │  🟡 12k │ │  🔴 0k  │          │ │
│  │  │  /min   │ │  /min   │ │  /min   │ │  /min   │          │ │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘          │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Queue Health                             │ │
│  │  Binance: ████████░░ 80% (45k/100k)                       │ │
│  │  OKX:     ██████░░░░ 60% (38k/100k)                       │ │
│  │  Coinbase:████░░░░░░ 40% (12k/100k)                       │ │
│  │  Kraken:  ░░░░░░░░░░  0% (0k/100k)                        │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

**Features**:
- Real-time metrics with auto-refresh
- Color-coded status indicators (🟢 Green, 🟡 Yellow, 🔴 Red)
- Trend indicators showing changes over time
- Quick access to detailed views

### 2. Venue Details View
**Purpose**: Detailed monitoring of individual exchange connections

**Layout**:
```
┌─────────────────────────────────────────────────────────────────┐
│                    Binance Venue Details                       │
├─────────────────────────────────────────────────────────────────┤
│  Connection: 🟢 Connected  |  Last Message: 2s ago            │
│  Reconnects: 3  |  Uptime: 1d 8h 45m  |  Mode: NORMAL         │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │   Messages      │  │   Latency       │  │   Errors        │ │
│  │   45,234/min    │  │   P99: 23ms     │  │   0.02%        │ │
│  │   📈 +8%        │  │   📉 -2ms       │  │   📉 -0.01%    │ │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Symbol Breakdown                         │ │
│  │  BTCUSDT:  ████████████████████ 18,234/min                │ │
│  │  ETHUSDT:  ████████████████     12,456/min                │ │
│  │  ADAUSDT:  ████████             8,234/min                 │ │
│  │  SOLUSDT:  ██████               6,310/min                 │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Recent Events                            │ │
│  │  14:32:15 - WebSocket reconnected (attempt 3)             │ │
│  │  14:31:45 - Queue utilization: 85% (congested mode)       │ │
│  │  14:31:12 - Normal mode restored                           │ │
│  │  14:30:58 - High message rate detected: 52k/min           │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

**Features**:
- Connection status and health metrics
- Per-symbol throughput breakdown
- Event history and alerts
- Manual reconnection controls

### 3. Configuration Management
**Purpose**: Runtime configuration updates and venue management

**Layout**:
```
┌─────────────────────────────────────────────────────────────────┐
│                    Configuration Management                     │
├─────────────────────────────────────────────────────────────────┤
│  Current Config: production.yaml  |  Last Updated: 2h ago      │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Venue Configuration                     │ │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐          │ │
│  │  │ Binance │ │   OKX   │ │Coinbase │ │  Kraken │          │ │
│  │  │  🟢 ON  │ │  🟢 ON  │ │  🟡 ON  │ │  🔴 OFF │          │ │
│  │  │ [Edit]  │ │ [Edit]  │ │ [Edit]  │ │ [Edit]  │          │ │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘          │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    System Settings                          │ │
│  │  Queue Capacity:     [100,000] per venue                   │ │
│  │  Reorder Window:     [10ms]                                │ │
│  │  Batch Size:         [512-10,000]                          │ │
│  │  Congestion Threshold: [70%]                               │ │
│  │  Recovery Threshold:   [50%]                               │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Publishing Settings                      │ │
│  │  Kafka Bootstrap:    [localhost:9092]                      │ │
│  │  Kafka Topic:        [marketdata.events]                   │ │
│  │  Redis Host:         [localhost:6379]                      │ │
│  │  Snapshot Interval:  [100ms]                               │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  [Save Configuration]  [Reload from File]  [Reset to Defaults] │
└─────────────────────────────────────────────────────────────────┘
```

**Features**:
- Real-time configuration editing
- Venue enable/disable controls
- Validation and error reporting
- Configuration history and rollback

### 4. Performance Analytics
**Purpose**: Historical performance analysis and trend monitoring

**Layout**:
```
┌─────────────────────────────────────────────────────────────────┐
│                    Performance Analytics                       │
├─────────────────────────────────────────────────────────────────┤
│  Time Range: [Last 24h] [Last 7d] [Last 30d] [Custom]         │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Throughput Trends                        │ │
│  │  ┌─────────────────────────────────────────────────────┐   │ │
│  │  │ 300k ┤                                           │   │ │
│  │  │ 250k ┤     ╭─╮                                   │   │ │
│  │  │ 200k ┤   ╭─╯ ╰─╮                                 │   │ │
│  │  │ 150k ┤ ╭─╯     ╰─╮                               │   │ │
│  │  │ 100k ┤╱           ╰─╮                             │   │ │
│  │  │  50k ┤              ╰─╮                           │   │ │
│  │  │   0k ┤                ╰─╮                         │   │ │
│  │  └─────────────────────────────────────────────────────┘   │ │
│  │  00:00  04:00  08:00  12:00  16:00  20:00  24:00          │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                    Latency Distribution                     │ │
│  │  ┌─────────────────────────────────────────────────────┐   │ │
│  │  │ 100ms ┤                                           │   │ │
│  │  │  80ms ┤     ╭─╮                                   │   │ │
│  │  │  60ms ┤   ╭─╯ ╰─╮                                 │   │ │
│  │  │  40ms ┤ ╭─╯     ╰─╮                               │   │ │
│  │  │  20ms ┤╱           ╰─╮                             │   │ │
│  │  │   0ms ┤              ╰─╮                           │   │ │
│  │  └─────────────────────────────────────────────────────┘   │ │
│  │  P50: 12ms  P95: 28ms  P99: 45ms  P99.9: 78ms            │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

**Features**:
- Interactive time-series charts
- Multiple time range selections
- Statistical summaries (P50, P95, P99, P99.9)
- Export capabilities for data analysis

## REST API Interface

### 1. Health and Status Endpoints

#### GET /health
**Purpose**: Health check endpoint for load balancers and monitoring

**Response**:
```json
{
  "status": "UP",
  "timestamp": "2024-01-15T14:32:15Z",
  "uptime": "2d14h32m15s",
  "version": "1.0.0",
  "components": {
    "kafka": "UP",
    "redis": "UP",
    "venues": {
      "binance": "UP",
      "okx": "UP",
      "coinbase": "UP"
    }
  }
}
```

#### GET /status
**Purpose**: Detailed system status and metrics

**Response**:
```json
{
  "running": true,
  "throughput": {
    "current": 245000,
    "peak": 320000,
    "average": 180000
  },
  "latency": {
    "p50": 12.5,
    "p95": 28.3,
    "p99": 45.7,
    "p999": 78.2
  },
  "venues": [
    {
      "name": "binance",
      "connected": true,
      "messagesPerMinute": 45000,
      "queueUtilization": 0.45,
      "lastMessage": "2024-01-15T14:32:13Z"
    }
  ]
}
```

### 2. Configuration Management Endpoints

#### GET /config
**Purpose**: Retrieve current configuration

**Response**:
```json
{
  "venues": [
    {
      "name": "binance",
      "enabled": true,
      "websocketUri": "wss://stream.binance.com:9443/ws",
      "symbols": ["BTCUSDT", "ETHUSDT"],
      "channels": ["trades", "bookTicker"]
    }
  ],
  "fanIn": {
    "queueCapacityPerVenue": 100000,
    "reorderWindowMs": 10,
    "minBatchSize": 512,
    "maxBatchSize": 10000
  }
}
```

#### PUT /config/venues/{venue}
**Purpose**: Update venue configuration

**Request**:
```json
{
  "enabled": true,
  "symbols": ["BTCUSDT", "ETHUSDT", "ADAUSDT"],
  "channels": ["trades", "bookTicker", "depth@100ms"]
}
```

#### POST /config/reload
**Purpose**: Reload configuration from file

**Response**:
```json
{
  "success": true,
  "message": "Configuration reloaded successfully",
  "timestamp": "2024-01-15T14:32:15Z"
}
```

### 3. Control Endpoints

#### POST /control/venues/{venue}/reconnect
**Purpose**: Force reconnection of a venue

**Response**:
```json
{
  "success": true,
  "message": "Reconnection initiated for venue: binance"
}
```

#### POST /control/venues/{venue}/enable
**Purpose**: Enable a venue

**Response**:
```json
{
  "success": true,
  "message": "Venue enabled: binance"
}
```

#### POST /control/venues/{venue}/disable
**Purpose**: Disable a venue

**Response**:
```json
{
  "success": true,
  "message": "Venue disabled: binance"
}
```

### 4. Metrics Endpoints

#### GET /metrics
**Purpose**: Prometheus metrics endpoint

**Response** (Prometheus format):
```
# HELP fanin_messages_received_total Total messages received from venues
# TYPE fanin_messages_received_total counter
fanin_messages_received_total{venue="binance"} 2.345e+06
fanin_messages_received_total{venue="okx"} 1.876e+06

# HELP fanin_latency_recv_to_publish_ms Latency from receive to publish
# TYPE fanin_latency_recv_to_publish_ms histogram
fanin_latency_recv_to_publish_ms_bucket{le="10"} 1.234e+06
fanin_latency_recv_to_publish_ms_bucket{le="50"} 2.345e+06
fanin_latency_recv_to_publish_ms_bucket{le="100"} 2.456e+06
```

## Command Line Interface

### 1. Application Startup
```bash
# Start with default configuration
java -jar md-fanin.jar

# Start with custom configuration file
java -jar md-fanin.jar /path/to/config.yaml

# Start with environment variables
VENUES="BINANCE,OKX" KAFKA_BOOTSTRAP="kafka:9092" java -jar md-fanin.jar
```

### 2. Management Commands
```bash
# Check application status
curl http://localhost:8080/health

# Get detailed metrics
curl http://localhost:8080/status

# Reload configuration
curl -X POST http://localhost:8080/config/reload

# Enable a venue
curl -X POST http://localhost:8080/control/venues/binance/enable

# Get Prometheus metrics
curl http://localhost:9090/metrics
```

## Mobile Interface (Future)

### 1. Mobile Dashboard
**Purpose**: Mobile-optimized monitoring interface

**Features**:
- Responsive design for mobile devices
- Push notifications for critical alerts
- Simplified metrics display
- Quick action buttons for common operations

### 2. Mobile App Features
- Real-time alerts and notifications
- Offline metric viewing
- Quick venue status checks
- Emergency stop functionality

## Integration Interfaces

### 1. Webhook Notifications
**Purpose**: Send alerts to external systems

**Configuration**:
```json
{
  "webhooks": [
    {
      "name": "slack-alerts",
      "url": "https://hooks.slack.com/services/...",
      "events": ["venue_disconnected", "high_error_rate", "queue_full"]
    }
  ]
}
```

### 2. Kafka Control Topics
**Purpose**: Runtime control via Kafka messages

**Topics**:
- `marketdata.control`: Configuration updates
- `marketdata.alerts`: System alerts and notifications
- `marketdata.health`: Health status updates

### 3. Grafana Integration
**Purpose**: Advanced monitoring and alerting

**Features**:
- Pre-built dashboards
- Custom alert rules
- Historical data analysis
- Multi-instance monitoring

## User Experience Considerations

### 1. Responsiveness
- All interfaces designed for sub-second response times
- Progressive loading for large datasets
- Real-time updates without page refresh

### 2. Accessibility
- WCAG 2.1 AA compliance
- Keyboard navigation support
- Screen reader compatibility
- High contrast mode support

### 3. Internationalization
- Multi-language support
- Timezone-aware displays
- Localized number formatting
- Currency symbol support

### 4. Security
- Role-based access control
- Session management
- CSRF protection
- Input validation and sanitization
