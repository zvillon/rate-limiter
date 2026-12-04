package main

import (
	"time"
)

type Event struct {
	Source    string `json:"source"`
	Type      string `json:"type"`
	Payload   string
	Timestamp time.Time
}
