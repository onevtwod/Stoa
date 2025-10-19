# Market Data Fan-In Service - System Design

## Architecture Overview

The Market Data Fan-In service is designed as a high-performance, scalable system for aggregating real-time market data from multiple cryptocurrency exchanges. The architecture follows a pipeline pattern with clear separation of concerns and robust error handling.

## High-Level Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Exchange A    │    │   Exchange B    │    │   Exchange C    │
│   (Binance)     │    │   (OKX)         │    │   (Coinbase)    │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │
          │ WebSocket            │ WebSocket            │ WebSocket
          │                      │                      │
          ▼                      ▼                      ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  Venue Client   │    │  Venue Client   │    │  Venue Client   │
│  (Virtual       │    │  (Virtual       │    │  (Virtual       │
│   Thread)       │    │   Thread)       │    │   Thread)       │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │
          │ RawEvent             │ RawEvent             │ RawEvent
          │                      │                      │
          ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Bounded Queues                               │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │ Venue Queue │  │ Venue Queue │  │ Venue Queue │            │
│  │    A        │  │    B        │  │    C        │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
└─────────────────────────────────────────────────────────────────┘
          │                      │                      │
          │                      │                      │
          ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Batcher & Normalizer                         │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │ Normalizer  │  │ Reorder     │  │ Deduplicator│            │
│  │             │  │ Buffer      │  │             │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
└─────────────────────────────────────────────────────────────────┘
          │
          │ MdEvent
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Publishers                                   │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │   Kafka     │  │   Redis     │  │  Snapshots  │            │
│  │ Publisher   │  │ Publisher   │  │ Publisher   │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
└─────────────────────────────────────────────────────────────────┘
          │                      │                      │
          ▼                      ▼                      ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Downstream    │    │   Real-time     │    │   Analytics     │
│   Consumers     │    │   Consumers     │    │   Systems       │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Component Design

### 1. WebSocket Ingress Layer

**Purpose**: Establish and maintain WebSocket connections to multiple exchanges

**Key Components**:
- `VenueClient`: Manages individual WebSocket connections using Java 21 virtual threads
- `VenueParser`: Interface for venue-specific message parsing
- `VenueListener`: WebSocket event handler with backpressure support

**Design Decisions**:
- **Virtual Threads**: Use Java 21 virtual threads for efficient concurrent WebSocket handling
- **Bounded Queues**: Implement backpressure with configurable queue sizes
- **Exponential Backoff**: Automatic reconnection with jitter to prevent thundering herd
- **Venue Isolation**: Separate queues per venue to prevent one noisy venue from affecting others

### 2. Queue Management System

**Purpose**: Provide bounded buffering with intelligent backpressure handling

**Key Components**:
- `VenueQueue`: Wraps ArrayBlockingQueue with metrics and statistics
- `DrainPolicy`: Adaptive batch sizing based on queue conditions
- `QueueMonitor`: Monitors queue health and switches QoS modes

**Design Decisions**:
- **Per-Venue Queues**: Isolate venues to prevent cross-contamination
- **Adaptive Batching**: Dynamic batch sizes based on queue depth and processing time
- **QoS Modes**: NORMAL/CONGESTED modes for graceful degradation
- **Metrics Integration**: Comprehensive monitoring of queue health

### 3. Event Processing Pipeline

**Purpose**: Normalize, reorder, and deduplicate market data events

**Key Components**:
- `Normalizer`: Converts venue-specific formats to standardized MdEvent
- `ReorderBuffer`: Handles out-of-order delivery within time windows
- `EventDeduplicator`: Removes duplicate events using LFU cache
- `Batcher`: Coordinates the processing pipeline

**Design Decisions**:
- **Time-Window Reordering**: Configurable window (5-20ms) for handling out-of-order events
- **Lightweight Deduplication**: Small LFU cache to detect recent duplicates
- **Venue-Specific Parsing**: Pluggable parsers for different exchange formats
- **QoS-Aware Processing**: Reduced processing in congested mode

### 4. Publishing System

**Purpose**: Deliver processed events to downstream systems

**Key Components**:
- `KafkaPublisher`: Durable event streaming with batching and compression
- `RedisPublisher`: Ultra-low latency pub/sub for real-time consumers
- `SnapshotPublisher`: Periodic market state snapshots

**Design Decisions**:
- **Dual Publishing**: Both Kafka (durability) and Redis (latency) for different use cases
- **Async Publishing**: Non-blocking publish operations with error handling
- **Snapshot Generation**: 100ms periodic snapshots for state reconstruction
- **Configurable Partitioning**: Support for symbol-based partitioning strategies

## Data Flow Design

### 1. Ingress Flow
```
WebSocket Message → VenueParser → RawEvent → VenueQueue
```

### 2. Processing Flow
```
VenueQueue → Batcher → Normalizer → ReorderBuffer → Deduplicator → MdEvent
```

### 3. Publishing Flow
```
MdEvent → KafkaPublisher → Kafka Topic
MdEvent → RedisPublisher → Redis Channel
MdEvent → SnapshotPublisher → Periodic Snapshots
```

## Performance Design

### 1. Throughput Optimization
- **Virtual Threads**: Efficient concurrent WebSocket handling
- **Batching**: Adaptive batch sizes for optimal throughput
- **Compression**: LZ4 compression for Kafka messages
- **Connection Pooling**: Reuse HTTP connections for WebSocket upgrades

### 2. Latency Optimization
- **Bounded Queues**: Prevent unbounded queuing delays
- **Time-Window Reordering**: Small windows (5-20ms) for minimal latency impact
- **Redis Publishing**: Direct pub/sub for ultra-low latency
- **CPU Affinity**: Pin critical threads to specific CPU cores (future)

### 3. Memory Optimization
- **Record Types**: Immutable records for GC efficiency
- **Buffer Reuse**: Reuse collections and buffers where possible
- **Bounded Caches**: Limit deduplicator and reorder buffer sizes
- **G1 GC**: Tuned for low-latency garbage collection

## Reliability Design

### 1. Fault Tolerance
- **Circuit Breakers**: Prevent cascade failures
- **Graceful Degradation**: QoS modes for handling overload
- **Automatic Recovery**: Self-healing WebSocket connections
- **Error Isolation**: Venue-specific error handling

### 2. Data Consistency
- **Monotonic Timestamps**: Use monotonic clocks for ordering
- **Sequence Numbers**: Handle venue-provided sequence numbers
- **Gap Detection**: Detect and report sequence gaps
- **Snapshot Recovery**: Periodic snapshots for state reconstruction

### 3. Operational Resilience
- **Health Checks**: Readiness and liveness probes
- **Graceful Shutdown**: Configurable shutdown timeouts
- **Configuration Hot-Reload**: Runtime configuration updates
- **Comprehensive Logging**: Structured logging for debugging

## Scalability Design

### 1. Horizontal Scaling
- **Stateless Processing**: No shared state between instances
- **Symbol Partitioning**: Distribute load by trading symbols
- **Load Balancing**: Multiple instances behind load balancer
- **Kafka Partitioning**: Parallel processing of different symbols

### 2. Vertical Scaling
- **Virtual Threads**: Efficient use of available CPU cores
- **Adaptive Batching**: Scale batch sizes with available resources
- **Memory Tuning**: Optimize heap sizes for workload
- **CPU Affinity**: Pin threads to specific cores for cache efficiency

## Security Design

### 1. Authentication
- **API Key Management**: Secure storage and rotation of exchange API keys
- **TLS Encryption**: All WebSocket connections over TLS 1.2+
- **Environment Variables**: Sensitive configuration via environment

### 2. Authorization
- **Rate Limiting**: Prevent abuse of exchange APIs
- **Access Control**: Restrict access to management endpoints
- **Audit Logging**: Log all significant operations

### 3. Data Protection
- **Encryption in Transit**: TLS for all external communications
- **Data Retention**: Configurable retention policies
- **Privacy Controls**: No storage of sensitive user data

## Monitoring and Observability

### 1. Metrics
- **Micrometer Integration**: Standard metrics collection
- **Prometheus Export**: Metrics endpoint for Prometheus scraping
- **Custom Metrics**: Business-specific metrics (throughput, latency, errors)
- **HdrHistogram**: High-resolution latency measurements

### 2. Logging
- **Structured Logging**: JSON-formatted logs for parsing
- **Log Levels**: Appropriate log levels for different environments
- **Correlation IDs**: Track requests across components
- **Performance Logging**: Log slow operations and bottlenecks

### 3. Tracing
- **Distributed Tracing**: Track requests across service boundaries
- **Span Annotations**: Add business context to traces
- **Sampling**: Configurable sampling rates for production

## Configuration Design

### 1. Configuration Sources
- **YAML Files**: Human-readable configuration
- **Environment Variables**: Override for deployment-specific settings
- **Hot Reload**: Runtime configuration updates via control topics
- **Validation**: Configuration validation on startup

### 2. Configuration Structure
- **Type Safety**: Strongly-typed configuration records
- **Defaults**: Sensible defaults for all configuration options
- **Documentation**: Inline documentation for all configuration options
- **Validation**: Runtime validation of configuration values

## Deployment Design

### 1. Containerization
- **Docker**: Multi-stage builds for optimized images
- **Distroless**: Minimal base images for security
- **JVM Tuning**: Optimized JVM flags for containerized deployment
- **Health Checks**: Container health check endpoints

### 2. Orchestration
- **Kubernetes**: Native Kubernetes deployment manifests
- **Helm Charts**: Parameterized deployment templates
- **Service Mesh**: Integration with service mesh for observability
- **Auto-scaling**: Horizontal Pod Autoscaler based on metrics

### 3. CI/CD
- **Automated Testing**: Comprehensive test suite in CI pipeline
- **Security Scanning**: Vulnerability scanning in build process
- **Performance Testing**: Load testing in staging environment
- **Blue-Green Deployment**: Zero-downtime deployment strategy

## Future Enhancements

### 1. Advanced Features
- **Order Book Reconstruction**: Real-time order book state
- **Cross-Venue Arbitrage**: Detect arbitrage opportunities
- **Machine Learning**: Anomaly detection and prediction
- **Real-time Analytics**: Stream processing for analytics

### 2. Performance Improvements
- **Native Compilation**: GraalVM native images for faster startup
- **Zero-Copy**: Reduce memory allocations in hot paths
- **SIMD Instructions**: Vectorized processing for batch operations
- **Custom Protocols**: Binary protocols for reduced overhead

### 3. Operational Improvements
- **Chaos Engineering**: Automated failure testing
- **A/B Testing**: Feature flag system for gradual rollouts
- **Cost Optimization**: Dynamic resource allocation
- **Multi-Region**: Global deployment with data replication
