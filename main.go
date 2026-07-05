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
	var host string
	var port int
	var maxTimeout int
	flag.StringVar(&host, "host", "127.0.0.1", "host")
	flag.IntVar(&port, "port", 8080, "port")
	flag.IntVar(&maxTimeout, "maxTimeout", 60, "max timeout in seconds")
	flag.Parse()

	var m sync.Mutex
	var queues = make(map[string]*Queue)

	getQueue := func(queueName string) *Queue {
		m.Lock()
		defer m.Unlock()
		queue, ok := queues[queueName]
		if !ok {
			queue = NewQueue()
			queues[queueName] = queue
		}
		return queue
	}

	mux := http.NewServeMux()

	// PUT /{queue}?v={message string}
	mux.HandleFunc("PUT /{queue}", func(w http.ResponseWriter, r *http.Request) {
		queueName := r.PathValue("queue")
		message := r.URL.Query().Get("v")
		if message == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		queue := getQueue(queueName)

		queue.Push(message)
		w.WriteHeader(http.StatusOK)
	})
	// GET /{queue}?timeout={seconds}
	mux.HandleFunc("GET /{queue}", func(w http.ResponseWriter, r *http.Request) {
		queueName := r.PathValue("queue")
		timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
		timeout = min(timeout, maxTimeout)
		log.Printf("GET queue: %s, timeout: %d", queueName, timeout)
		queue := getQueue(queueName)

		value, err := queue.Pop(time.Duration(timeout) * time.Second)
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(value))
	})

	ctx := context.Background()
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("Listening on %s:%d\n", host, port)
		if err := http.ListenAndServe(fmt.Sprintf("%s:%d", host, port), mux); err != nil {
			log.Fatal("Server forced to shutdown: %w", err)
		}
	}()

	<-ctx.Done()
	log.Printf("Goodbye!\n")
}

var ErrTimeout = errors.New("queue pop timeout")

type node[T any] struct {
	value T
	next  *node[T]
}

// Queue implements thread-safe, FIFO queue with read timeout support.
type Queue struct {
	mu       sync.Mutex
	head     *node[string]
	tail     *node[string]
	readHead *node[chan string]
	readTail *node[chan string]
}

func NewQueue() *Queue {
	return &Queue{}
}

func (q *Queue) Push(val string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Check if there are any waiting readers
	if q.readHead != nil {
		// Send the message to the first waiting reader
		reader := q.readHead
		q.readHead = q.readHead.next
		if q.readHead == nil {
			q.readTail = nil
		}
		reader.value <- val
		return
	}

	n := &node[string]{value: val}
	if q.head == nil {
		q.head = n
		q.tail = n
	} else {
		q.tail.next = n
		q.tail = n
	}

}

func (q *Queue) Pop(timeout time.Duration) (string, error) {
	q.mu.Lock()

	// Message in queue, exit early
	if q.head != nil {
		val := q.head.value
		q.head = q.head.next
		if q.head == nil {
			q.head = nil
		}
		q.mu.Unlock()
		return val, nil
	}
	// Timeout is invalid, exit early with error
	if timeout <= 0 {
		q.mu.Unlock()
		return "", ErrTimeout
	}

	// Message not in queue, add reader in reading queue
	reader := &node[chan string]{value: make(chan string, 1)}
	if q.readHead == nil {
		q.readHead = reader
		q.readTail = reader
	} else {
		q.readTail.next = reader
		q.readTail = reader
	}
	q.mu.Unlock()

	// Reader is in queue, wait for new message or timeout
	select {
	case val := <-reader.value:
		return val, nil
	case <-time.After(timeout):
		q.mu.Lock()
		defer q.mu.Unlock()
		// In case new value added right at timeout
		select {
		case val := <-reader.value:
			return val, nil
		default:
			q.removeReader(reader)
			return "", ErrTimeout
		}
	}
}

func (q *Queue) removeReader(target *node[chan string]) {
	if q.readHead == nil {
		return
	}

	if q.readHead == target {
		q.readHead = q.readHead.next
		if q.readHead == nil {
			q.readTail = nil
		}
		return
	}
	curr := q.readHead
	for curr.next != nil {
		if curr.next == target {
			curr.next = curr.next.next
			if curr.next == nil {
				q.readTail = nil
			}
			return
		}
		curr = curr.next
	}
}
