# Kafka with Go

A simple Go project demonstrating how to produce and consume messages using Kafka.

## Features

- Kafka producer written in Go
- Kafka consumer written in Go
- Buffered channel for message handling
- Concurrent message processing with goroutines
- Easy place to plug in database persistence or downstream jobs

## Architecture

The application follows a simple flow:

1. A ticker generates messages at a fixed interval.
2. The producer sends each message to Kafka.
3. The consumer reads messages from Kafka.
4. The consumer pushes messages into an internal Go channel.
5. The server handles each message concurrently.

## Project Structure

```text
.
├── main.go
├── internal
│   ├── consumer
│   └── producer
└── README.md
```

## Example Code

```go
package main

import (
	"fmt"
	"time"

	"github.com/prajat/go-kafka/internal/consumer"
	"github.com/prajat/go-kafka/internal/producer"
)

type Server struct {
	producer *producer.KafkaProducer
	consumer *consumer.KafkaConsumer
	msgCH    chan string
}

func NewServer() *Server {
	msgCh := make(chan string, 64)
	c, err := consumer.NewKafkaConsumer(msgCh)
	if err != nil {
		panic(err)
	}

	return &Server{
		producer: producer.NewKafkaProducer(""),
		consumer: c,
		msgCH:    msgCh,
	}
}

func (s *Server) produceMsg() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	id := 0
	for t := range ticker.C {
		msg := fmt.Sprintf("hello from kafka, msgID = %d, ts = %s", id, t.Format("15:20:20"))
		s.producer.Produce(msg)
		id++
	}
}

func (s *Server) handleMsg(msg string) {
	// database operation
	fmt.Printf("received msg = %s\n", msg)
}

func main() {
	s := NewServer()

	go s.produceMsg()

	for msg := range s.msgCH {
		go s.handleMsg(msg)
	}
}
```

## Prerequisites

- Go 1.21 or later
- Kafka broker running locally or remotely
- Access to the Kafka topic used by the application

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/prajat/go-kafka.git
cd go-kafka
```

### 2. Configure Kafka

Update your broker settings in the producer and consumer packages so they point to your Kafka cluster.

### 3. Run the application

```bash
go run main.go
```

## How It Works

- The producer creates a message every second.
- Each message contains an incrementing ID and timestamp.
- The consumer receives the message and forwards it through a Go channel.
- The handler processes the message asynchronously, making it easy to extend with database writes or API calls.

## Example Use Cases

- Event-driven services
- Background job processing
- Log streaming
- Notification pipelines
- Order or booking workflows

## Extending the Project

You can improve this project by adding:

- Topic configuration through environment variables
- Retry and dead-letter handling
- Message validation
- Structured logging
- Metrics and tracing
- Docker Compose for Kafka and Zookeeper
- Persistent storage for consumed messages

## Troubleshooting

- Make sure Kafka is running before starting the app.
- Ensure the producer and consumer use the same broker configuration.
- Confirm the Kafka topic exists and is accessible.
- Check network connectivity if Kafka is running in Docker or on a remote host.
