package main

import (
	"container/list"
	"context"
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Queue struct {
	mu       sync.Mutex
	messages *list.List
	waiters  *list.List
}

type MessageBroker struct {
	rwMu   sync.RWMutex
	queues map[string]*Queue
}

func NewBroker() *MessageBroker {
	return &MessageBroker{
		queues: make(map[string]*Queue),
	}
}

func (b *MessageBroker) getOrCreateBucket(queueName string) *Queue {
	b.rwMu.RLock()
	bucket, exists := b.queues[queueName]
	b.rwMu.RUnlock()

	if exists {
		return bucket
	}

	b.rwMu.Lock()
	defer b.rwMu.Unlock()

	// Повторно проверяем наличие очереди так как теперь блокируем мьютекс на запись. RWMUtex ускорит работу с глобальной мапов очередей.
	if bucket, exists = b.queues[queueName]; exists {
		return bucket
	}

	bucket = &Queue{
		messages: list.New(),
		waiters:  list.New(),
	}
	b.queues[queueName] = bucket
	return bucket
}

func (b *MessageBroker) Put(queueName, msg string) {
	bucket := b.getOrCreateBucket(queueName)

	bucket.mu.Lock()
	defer bucket.mu.Unlock()

	if bucket.waiters.Len() > 0 {
		element := bucket.waiters.Front()
		bucket.waiters.Remove(element)

		ch := element.Value.(chan string)
		ch <- msg
		return
	}

	bucket.messages.PushBack(msg)
}

func (b *MessageBroker) Get(queueName string, timeout time.Duration) (string, bool) {
	bucket := b.getOrCreateBucket(queueName)

	bucket.mu.Lock()

	if bucket.messages.Len() > 0 {
		element := bucket.messages.Front()
		bucket.messages.Remove(element)
		msg := element.Value.(string)
		bucket.mu.Unlock()
		return msg, true
	}

	if timeout <= 0 {
		bucket.mu.Unlock()
		return "", false
	}

	ch := make(chan string, 1)
	element := bucket.waiters.PushBack(ch)
	bucket.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	select {
	case msg := <-ch:
		return msg, true
	case <-ctx.Done():
		bucket.mu.Lock()
		defer bucket.mu.Unlock()
		bucket.waiters.Remove(element)
		return "", false
	}
}

type Broker interface {
	Get(queueName string, timeout time.Duration) (string, bool)
	Put(queueName, msg string)
}

type Server struct {
	port   int
	broker Broker
}

func NewServer(broker Broker, port int) *Server {
	return &Server{
		port:   port,
		broker: broker,
	}
}

func (s *Server) Start() error {
	addr := fmt.Sprintf(":%d", s.port)

	fmt.Printf("Starting server at %s\n", addr)

	http.HandleFunc("/", s.handler)

	return http.ListenAndServe(addr, nil)
}

func (s *Server) handler(w http.ResponseWriter, r *http.Request) {
	queueName := strings.TrimPrefix(r.URL.Path, "/")

	if queueName == "" {
		http.Error(w, "Queue name is required in URL path", http.StatusBadRequest)

		return
	}

	switch r.Method {
	case http.MethodPut:
		msg := r.URL.Query().Get("v")

		if msg == "" {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		s.broker.Put(queueName, msg)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		var timeout time.Duration

		if tStr := r.URL.Query().Get("timeout"); tStr != "" {
			if seconds, err := strconv.Atoi(tStr); err == nil && seconds > 0 {
				timeout = time.Duration(seconds) * time.Second
			} else {
				w.WriteHeader(http.StatusBadRequest)

				return
			}
		}

		msg, found := s.broker.Get(queueName, timeout)
		if !found {
			w.WriteHeader(http.StatusNotFound)

			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte(msg))

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)

		return
	}
}

func main() {
	portPtr := flag.Int("port", 8080, "Port to listen on")
	flag.Parse()

	broker := NewBroker()

	server := NewServer(broker, *portPtr)
	if err := server.Start(); err != nil {
		fmt.Printf("Server error: %s\n", err)
	}
}
