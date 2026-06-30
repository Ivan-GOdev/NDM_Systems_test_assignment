package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

type queue struct {
	items   []string
	waiters []*waiter
}

type waiter struct {
	ch chan string
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) getQueue(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)
	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w.ch <- msg
		return
	}
	q.items = append(q.items, msg)
}

func (b *broker) get(name string, timeout time.Duration, done <-chan struct{}) (string, bool) {
	b.mu.Lock()
	q := b.getQueue(name)
	if len(q.items) > 0 {
		msg := q.items[0]
		q.items = q.items[1:]
		b.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		b.mu.Unlock()
		return "", false
	}

	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-w.ch:
		return msg, true
	case <-timer.C:
		if b.removeWaiter(name, w) {
			return "", false
		}
		return <-w.ch, true
	case <-done:
		if b.removeWaiter(name, w) {
			return "", false
		}
		return <-w.ch, true
	}
}

func (b *broker) removeWaiter(name string, w *waiter) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.queues[name]
	if q == nil {
		return false
	}
	for i, current := range q.waiters {
		if current == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return true
		}
	}
	return false
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run main.go port_number")
		os.Exit(1)
	}

	b := newBroker()
	server := &http.Server{
		Addr:    ":" + os.Args[1],
		Handler: http.HandlerFunc(b.handle),
	}
	if err := server.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (b *broker) handle(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	switch r.Method {
	case http.MethodPut:
		values, ok := r.URL.Query()["v"]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.put(name, values[0])
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		timeout, ok := parseTimeout(r)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		msg, ok := b.get(name, timeout, r.Context().Done())
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(msg))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func parseTimeout(r *http.Request) (time.Duration, bool) {
	values, ok := r.URL.Query()["timeout"]
	if !ok {
		return 0, true
	}
	n, err := strconv.Atoi(values[0])
	if err != nil || n < 0 {
		return 0, false
	}
	return time.Duration(n) * time.Second, true
}
