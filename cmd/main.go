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
	fmt.Printf("recieved msg = %s\n", msg)
}

func main() {
	s := NewServer()

	go s.produceMsg()

	for msg := range s.msgCH {
		go s.handleMsg(msg)
	}
}
