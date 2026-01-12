package model

import (
	"log"
	"sync"
)

type Logger struct {
	mu sync.Mutex
}

func (l *Logger) Printf(format string, v ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	log.Printf(format, v...)
}
