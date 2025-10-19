# Market Data Fan-In Service

A production-grade multi-exchange ticker fan-in service built with Java 21 that aggregates real-time market data from multiple cryptocurrency exchanges via WebSockets, normalizes the data, and publishes it to downstream systems.

## Features

- **Multi-Exchange Support**: WebSocket connections to Binance, OKX, Coinbase, and more
- **High Performance**: Processes 200k+ messages/minute with P99 latency <80ms
- **Virtual Threads**: Java 21 virtual threads for efficient concurrent WebSocket handling
- **Backpressure Handling**: Intelligent queue management with QoS modes
- **Event Reordering**: Time-window reordering for out-of-order message handling
- **Deduplication**: Lightweight LFU cache for duplicate detection
- **Dual Publishing**: Both Kafka (durability) and Redis (low-latency) publishing
- **Comprehensive Metrics**: Micrometer/Prometheus integration with HdrHistogram
- **Container Ready**: Docker and Kubernetes deployment support

## Architecture

```
[Exchange A]   [Exchange B]   [Exchange C]  →  [WebSocket Ingress]
      ↓              ↓              ↓
[Venue Queue]  [Venue Queue]  [Venue Queue]  →  [Bounded Queues]
      ↓              ↓              ↓
[Batcher & Normalizer] → [Reorder Buffer] → [Deduplicator]
      ↓
[Kafka Publisher] + [Redis Publisher] + [Snapshot Publisher]
      ↓
[Downstream Consumers]
```

## Quick Start

### Prerequisites

- Java 21+
- Maven 3.8+
- Docker & Docker Compose

### Local Development

1. **Clone and Build**
   ```bash
   git clone <repository-url>
   cd Stoa
   mvn clean package
   ```

2. **Run with Docker Compose**
   ```bash
   docker-compose up -d
   ```

3. **Access Services**
   - Market Data Service: http://localhost:8080
   - Grafana Dashboard: http://localhost:3000 (admin/admin)
   - Prometheus: http://localhost:9090
   - Kafka UI: http://localhost:8084
   - Redis Commander: http://localhost:8085

### Configuration

The service can be configured via:

- **YAML files**: `src/main/resources/application.yaml`
- **Environment variables**: Override any configuration
- **Docker Compose**: Environment-specific settings

Example configuration:
```yaml
venues:
  - name: BINANCE
    ws: wss://stream.binance.com:9443/ws
    symbols: [BTCUSDT, ETHUSDT]
    channels: [trades, bookTicker]

fanIn:
  queueCapacityPerVenue: 100000
  reorderWindowMs: 10
  minBatchSize: 512
  maxBatchSize: 10000

kafka:
  bootstrap: localhost:9092
  topic: marketdata.events
```

## API Endpoints

### Health & Status
- `GET /health` - Health check
- `GET /status` - Detailed system status
- `GET /metrics` - Prometheus metrics

### Configuration
- `GET /config` - Current configuration
- `PUT /config/venues/{venue}` - Update venue config
- `POST /config/reload` - Reload configuration

### Control
- `POST /control/venues/{venue}/reconnect` - Force reconnection
- `POST /control/venues/{venue}/enable` - Enable venue
- `POST /control/venues/{venue}/disable` - Disable venue

## Performance Targets

- **Throughput**: ≥200k messages/minute across 5+ venues
- **Latency**: P99 end-to-end ≤80ms (receive → publish)
- **Burst Handling**: 3-5× sustained burst rates for 10+ seconds
- **Reliability**: Zero data loss during normal operations
- **Availability**: 99.9% uptime target

## Monitoring

### Metrics
- Queue depths and utilization
- Message rates per venue
- Latency percentiles (P50, P95, P99, P99.9)
- Error rates and reconnection counts
- Throughput and batch sizes

### Dashboards
- Real-time system overview
- Per-venue performance metrics
- Historical trend analysis
- Alert management

### Alerts
- High queue utilization
- Connection failures
- High error rates
- Latency spikes

## Development

### Project Structure
```
src/main/java/com/stoa/md/
├── app/           # Main application class
├── config/        # Configuration management
├── ingress/       # WebSocket ingress system
├── model/         # Data models
├── normalize/     # Event processing pipeline
├── publish/       # Publishing system
├── queue/         # Queue management
└── metrics/       # Metrics and observability
```

### Building
```bash
# Compile and test
mvn clean compile test

# Package application
mvn clean package

# Run application
java -jar target/md-fanin-*.jar
```

### Testing
```bash
# Unit tests
mvn test

# Integration tests
mvn verify

# Load testing
docker-compose -f docker-compose.load-test.yml up
```

## Deployment

### Docker
```bash
# Build image
docker build -t stoa/md-fanin:latest .

# Run container
docker run -p 8080:8080 -p 9090:9090 stoa/md-fanin:latest
```

### Kubernetes
```bash
# Deploy to Kubernetes
kubectl apply -f k8s/

# Check deployment
kubectl get pods -l app=md-fanin
```

### Production Considerations
- Resource limits and requests
- Health check configuration
- Monitoring and alerting setup
- Backup and disaster recovery
- Security hardening

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

### Code Style
- Follow Java coding standards
- Use meaningful variable names
- Add comprehensive documentation
- Include unit tests for new features

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Support

- **Documentation**: See `docs/` directory
- **Issues**: GitHub Issues
- **Discussions**: GitHub Discussions
- **Email**: support@stoa.com

## Roadmap

### Phase 1 (Current)
- ✅ Core WebSocket ingress system
- ✅ Event processing pipeline
- ✅ Kafka and Redis publishing
- ✅ Basic monitoring and metrics

### Phase 2 (Next)
- 🔄 Additional venue support
- 🔄 Order book reconstruction
- 🔄 Advanced analytics
- 🔄 Machine learning features

### Phase 3 (Future)
- 📋 Cross-venue arbitrage detection
- 📋 Real-time risk calculations
- 📋 Multi-region deployment
- 📋 Advanced security features
