# SSE Service

Real-time Server-Sent Events (SSE) gateway for streaming EduPulse events to connected clients.

## Overview

The SSE Service consumes events from Kafka topics and streams them to connected frontend clients in real-time. It
provides:

- Real-time event streaming via SSE
- Session-based connection management (studentId + sessionId)
- Reconnection support with event buffering
- Connection limits and timeout handling
- Prometheus metrics

## Architecture

```
Kafka Topics                    SSE Service                    Clients
┌──────────────────┐           ┌─────────────────┐           ┌─────────┐
│ engagement.scores│──────────▶│                 │──────────▶│ Browser │
├──────────────────┤           │  Kafka Consumer │           └─────────┘
│ session.events   │──────────▶│       ↓         │           ┌─────────┐
├──────────────────┤           │  Event Router   │──────────▶│ Browser │
│ adapt.actions    │──────────▶│       ↓         │           └─────────┘
└──────────────────┘           │  SSE Emitter    │
                               └─────────────────┘
```

## API Endpoints

### SSE Stream

```
GET /sse/student/{studentId}/session/{sessionId}
```

Establishes an SSE connection for receiving real-time events.

**Headers:**

- `Last-Event-ID` (optional): For reconnection, resumes from this event ID

**Response:** `text/event-stream`

**Events:**

- `ENGAGEMENT` - Engagement score updates
- `SESSION` - Session state events
- `ADAPT_ACTION` - Difficulty adaptation events
- `HEARTBEAT` - Keep-alive events

### Health Check

```
GET /sse/health
```

Returns service health and connection statistics.

### Statistics

```
GET /sse/stats
```

Returns detailed routing and buffer statistics.

## Configuration

### Application Properties

```yaml
app:
  sse:
    heartbeat-interval: 30000      # Heartbeat interval (ms)
    max-connections-per-session: 5 # Max concurrent connections per session
    connection-timeout: 600000     # Connection timeout (ms)
    enable-buffering: true         # Enable event buffering for reconnection
    buffer-size: 50                # Max buffered events per session
  kafka:
    topics:
      engagement: engagement.scores
      session: session.events
      adapt: adapt.actions
```

### Environment Variables

| Variable                     | Description                 | Required |
|------------------------------|-----------------------------|----------|
| `BOOTSTRAP_SERVERS`          | Kafka bootstrap servers     | Yes      |
| `KAFKA_API_KEY`              | Confluent Cloud API key     | Yes      |
| `KAFKA_API_SECRET`           | Confluent Cloud API secret  | Yes      |
| `SCHEMA_REGISTRY_URL`        | Schema Registry URL         | Yes      |
| `SCHEMA_REGISTRY_API_KEY`    | Schema Registry API key     | Yes      |
| `SCHEMA_REGISTRY_API_SECRET` | Schema Registry API secret  | Yes      |
| `SPRING_PROFILES_ACTIVE`     | Active profile (dev/prod)   | No       |
| `SERVER_PORT`                | Server port (default: 8080) | No       |

## Building

### Maven Build

```bash
./mvnw clean install
```

### Docker Build

```bash
docker build --build-context common=../common -t sse-service .
```

Or using the project Makefile from the EduPulse repository root:

```bash
make docker-build-sse-service
make docker-push-sse-service
```

## Running

### Local Development

```bash
# Start with dev profile
./mvnw spring-boot:run -Dspring-boot.run.profiles=dev

# Or with environment variables
BOOTSTRAP_SERVERS=localhost:9092 ./mvnw spring-boot:run
```

### Docker

```bash
docker run -p 8083:8080 \
  -e BOOTSTRAP_SERVERS=kafka:9092 \
  -e KAFKA_API_KEY=your-key \
  -e KAFKA_API_SECRET=your-secret \
  us-central1-docker.pkg.dev/edupulse-483220/edupulse/sse-service:latest
```

## Client Usage

### JavaScript Example

```javascript
const studentId = 'student-123';
const sessionId = 'session-456';

const eventSource = new EventSource(
  `/sse/student/${studentId}/session/${sessionId}`
);

eventSource.onopen = () => {
  console.log('SSE connection established');
};

eventSource.addEventListener('ENGAGEMENT', (event) => {
  const data = JSON.parse(event.data);
  console.log('Engagement score:', data.score);
});

eventSource.addEventListener('ADAPT_ACTION', (event) => {
  const data = JSON.parse(event.data);
  console.log('Difficulty adjustment:', data);
});

eventSource.onerror = (error) => {
  console.error('SSE error:', error);
};
```

### Reconnection Support

The service supports automatic reconnection via the `Last-Event-ID` header. Modern browsers handle this automatically.
Buffered events are replayed on reconnection.

## Metrics

Prometheus metrics are exposed at `/actuator/prometheus`:

- `sse_active_connections` - Current active SSE connections
- `sse_events_routed_total` - Total events routed by type
- `kafka_consumer_records_consumed_total` - Kafka records consumed

## Health Checks

Spring Boot Actuator endpoints:

- `/actuator/health/liveness` - Liveness probe
- `/actuator/health/readiness` - Readiness probe

## Profiles

| Profile  | Port | Log Level | Use Case              |
|----------|------|-----------|-----------------------|
| `dev`    | 8083 | DEBUG     | Local development     |
| `prod`   | 8080 | WARN      | Production deployment |
| `docker` | 8080 | INFO      | Container deployment  |

## Dependencies

- Spring Boot 3.x
- Spring Kafka
- Spring Data Redis (for distributed buffering)
- Micrometer + Prometheus
- edupulse-common (shared Avro events)
