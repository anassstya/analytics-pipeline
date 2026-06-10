package models

import (
	"time"
)

type Event struct {
	ID   string    `json:"id"`
	Type string    `json:"type"`
	Data string    `json:"data"`
	Time time.Time `json:"timestamp"`
}
