package ingest

import (
	"context"
	"errors"
	"log"
	"time"
)

type Pipeline struct {
	queue         chan Event
	saver         EventSaver
	batchSize     int
	flushInterval time.Duration
}

type EventSaver interface {
	InsertBatch(ctx context.Context, events []Event) error
}

var ErrQueueFull = errors.New("Ingestion file full")

func NewPipeline(saver EventSaver, bufferSize int, batchSize int, flushInterval time.Duration) *Pipeline {
	return &Pipeline{
		queue:         make(chan Event, bufferSize),
		saver:         saver,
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

func (p *Pipeline) StartWorker(ctx context.Context) {
	batch := make([]Event, 0, p.batchSize)

	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()

	log.Printf("Ingestion worker started (batch size: %d, interval: %v)", p.batchSize, p.flushInterval)

	for {
		select {
		case event := <-p.queue:
			batch = append(batch, event)

			if len(batch) >= p.batchSize {
				p.flush(batch, "Batch full")
				batch = batch[:0]
				ticker.Reset(p.flushInterval)
			}
		case <-ticker.C:
			if len(batch) > 0 {
				p.flush(batch, "Timeout over")
				batch = batch[:0]
			}
		case <-ctx.Done():
			log.Println("Stopping the worker, emptying unprocessed events")
			p.drainRemaining(batch)
			return
		}

	}
}

func (p *Pipeline) flush(batch []Event, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := p.saver.InsertBatch(ctx, batch); err != nil {
		log.Printf("[Batch error - %s] Failure while saving %d events: %v", reason, len(batch), err)
		return
	}

	log.Printf("[Batch Ok - %s] %d event(s) were inserted inside in PostgresSQL", reason, len(batch))
}

func (p *Pipeline) drainRemaining(currentBatch []Event) {
	for {
		select {
		case event := <-p.queue:
			currentBatch = append(currentBatch, event)
		default:
			if len(currentBatch) > 0 {
				p.flush(currentBatch, "Stopping server")
			}
			return
		}
	}
}
