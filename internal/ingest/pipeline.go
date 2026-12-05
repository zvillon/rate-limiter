package ingest

import (
	"errors"
	"time"
)

type Pipeline struct {
	queue         chan Event
	batchSize     int
	flushInterval time.Duration
}

var ErrQueueFull = errors.New("Ingestion file full")

func NewPipeline(bufferSize int, batchSize int, flushInterval time.Duration) *Pipeline {
	return &Pipeline{
		queue:         make(chan Event, bufferSize),
		batchSize:     batchSize,
		flushInterval: flushInterval,
	}
}

func (p *Pipeline) Enqueue(event Event) error {
	select {
	case p.queue <- event:
		return nil
	default:
		return ErrQueueFull
	}
}
