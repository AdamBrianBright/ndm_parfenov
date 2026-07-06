package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

func main() {
	host := flag.String("host", "127.0.0.1", "host")
	port := flag.Int("port", 8080, "port")
	maxTimeout := flag.Int("maxTimeout", 60, "max timeout in seconds")
	flag.Parse()

	service := NewService(*maxTimeout)

	ctx := context.Background()
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("Listening on %s:%d\n", *host, *port)
		if err := http.ListenAndServe(fmt.Sprintf("%s:%d", *host, *port), service); err != nil {
			log.Fatal("Server forced to shutdown: %w", err)
		}
	}()

	<-ctx.Done()
	log.Printf("Goodbye!\n")
}

type Service struct {
	*http.ServeMux

	queueMap   *QueueMap[string]
	maxTimeout int
}

func NewService(maxTimeout int) *Service {
	svc := &Service{
		queueMap:   NewQueueMap[string](),
		maxTimeout: maxTimeout,
		ServeMux:   http.NewServeMux(),
	}

	svc.HandleFunc("GET /{queue}", svc.getItemFromQueue)
	svc.HandleFunc("PUT /{queue}", svc.putItemInQueue)

	return svc
}

// GET /{queue}?timeout={seconds}
func (s *Service) getItemFromQueue(w http.ResponseWriter, r *http.Request) {
	queueName := r.PathValue("queue")
	timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
	timeout = min(timeout, s.maxTimeout)

	queue := s.queueMap.Get(queueName)
	value, err := queue.Pop(time.Duration(timeout) * time.Second)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(value))
}

// PUT /{queue}?v={message string}
func (s *Service) putItemInQueue(w http.ResponseWriter, r *http.Request) {
	queueName := r.PathValue("queue")
	message := r.URL.Query().Get("v")
	if message == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	queue := s.queueMap.Get(queueName)
	queue.Push(message)

	w.WriteHeader(http.StatusOK)
}

type QueueMap[T comparable] struct {
	mu     sync.Mutex
	values map[string]*Queue[T]
}

func NewQueueMap[T comparable]() *QueueMap[T] {
	return &QueueMap[T]{values: make(map[string]*Queue[T])}
}

func (q *QueueMap[T]) Get(name string) *Queue[T] {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue, ok := q.values[name]
	if !ok {
		queue = NewQueue[T]()
		q.values[name] = queue
	}

	return queue
}

// Queue implements thread-safe, FIFO queue with read timeout support.
type Queue[T comparable] struct {
	mu      sync.Mutex
	items   *LinkedList[T]
	readers *LinkedList[chan T]
}

func NewQueue[T comparable]() *Queue[T] {
	return &Queue[T]{
		items:   &LinkedList[T]{},
		readers: &LinkedList[chan T]{},
	}
}

func (q *Queue[T]) Push(val T) {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Check if there are any waiting readers
	if reader, ok := q.readers.Pop(); ok {
		reader <- val
		return
	}

	q.items.Push(val)
}

var ErrTimeout = errors.New("queue pop timeout")

func (q *Queue[T]) Pop(timeout time.Duration) (T, error) {
	q.mu.Lock()

	// Message in queue, exit early
	if val, ok := q.items.Pop(); ok {
		q.mu.Unlock()
		return val, nil
	}
	// Timeout is invalid, exit early with error
	if timeout <= 0 {
		q.mu.Unlock()
		var val T
		return val, ErrTimeout
	}

	// Message not in queue, add reader in reading queue
	reader := make(chan T, 1)
	q.readers.Push(reader)
	q.mu.Unlock()

	// Reader is in queue, wait for new message or timeout
	select {
	case val := <-reader:
		return val, nil
	case <-time.After(timeout):
		q.mu.Lock()
		defer q.mu.Unlock()
		// In case new value added right at timeout
		select {
		case val := <-reader:
			return val, nil
		default:
			q.readers.Delete(reader)
			var val T
			return val, ErrTimeout
		}
	}
}

type node[T any] struct {
	value T
	next  *node[T]
}

type LinkedList[T comparable] struct {
	head *node[T]
	tail *node[T]
}

func (l *LinkedList[T]) Push(val T) {
	if l.head == nil {
		l.head = &node[T]{value: val}
		l.tail = l.head
	} else {
		l.tail.next = &node[T]{value: val}
		l.tail = l.tail.next
	}
}

func (l *LinkedList[T]) Pop() (T, bool) {
	if l.head == nil {
		var val T
		return val, false
	}
	val := l.head.value
	l.head = l.head.next
	if l.head == nil {
		l.tail = nil
	}
	return val, true
}

func (l *LinkedList[T]) Delete(target T) {
	if l.head == nil {
		return
	}

	if l.head.value == target {
		l.head = l.head.next
		if l.head == nil {
			l.tail = nil
		}
		return
	}
	curr := l.head
	for curr.next != nil {
		if curr.next.value == target {
			curr.next = curr.next.next
			return
		}
		curr = curr.next
	}
}
