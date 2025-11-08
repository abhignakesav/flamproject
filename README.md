# queuectl

A CLI-based background job queue system with retry mechanism and Dead Letter Queue (DLQ).

## Features

- 🚀 **Job Queue Management**: Enqueue and manage background jobs via CLI
- 🔄 **Automatic Retries**: Configurable retry mechanism with exponential backoff
- 💀 **Dead Letter Queue**: Failed jobs after max retries are moved to DLQ
- 👷 **Worker Pool**: Run multiple workers concurrently for parallel job processing
- 💾 **Persistence**: SQLite database for job persistence across restarts
- ⚙️ **Configurable**: Customize retry limits, backoff strategies, and more

## Installation

```bash
npm install
```

## Usage

### Enqueue a Job

```bash
node bin/queuectl.js enqueue '{"id":"job1","command":"echo hello"}'
```

### Start Workers

```bash
node bin/queuectl.js worker start --count 3
```

### List Jobs

```bash
# List all jobs
node bin/queuectl.js list

# List jobs by state
node bin/queuectl.js list --state pending
node bin/queuectl.js list --state completed
node bin/queuectl.js list --state failed
```

### View Dead Letter Queue

```bash
node bin/queuectl.js dlq list
```

### Configure Settings

```bash
# Set max retries
node bin/queuectl.js config set max-retries 5

# Set backoff base
node bin/queuectl.js config set backoff-base 2

# Get configuration
node bin/queuectl.js config get max-retries
```

### Stop Workers

```bash
node bin/queuectl.js worker stop
```

## Testing

Run the validation tests:

```bash
npm test
```

## Requirements

- Node.js >= 14.0.0

## License

MIT

