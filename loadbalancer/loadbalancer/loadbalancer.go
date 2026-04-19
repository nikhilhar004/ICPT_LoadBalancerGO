package loadbalancer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type Algorithm int

const (
	RoundRobin Algorithm = iota
	WeightedRoundRobin
	LeastConnections
)

type ClientRequest struct {
	Weight int `json:"weight"`
}

type ClientResponse struct {
	WaitTime    time.Duration `json:"wait_time_ms"`
	ServerID    int           `json:"server_id"`
	ProcessedBy string        `json:"processed_by"`
}

type Backend struct {
	ID          int
	Address     string
	Weight      int
	Connections int64
}

func (b *Backend) ActiveConns() int64 {
	return atomic.LoadInt64(&b.Connections)
}

func (b *Backend) Increment() {
	atomic.AddInt64(&b.Connections, 1)
}

func (b *Backend) Decrement() {
	atomic.AddInt64(&b.Connections, -1)
}

type LoadBalancer struct {
	backends  []*Backend
	algorithm Algorithm
	mu        sync.Mutex

	rrIndex    int
	wrrIndex   int
	wrrCurrent int

	server   *http.Server
	listener net.Listener
}

func Start(serverAddrs []string, algo Algorithm) (*LoadBalancer, string) {
	backends := make([]*Backend, len(serverAddrs))
	for i, addr := range serverAddrs {
		w := i + 1
		backends[i] = &Backend{
			ID:      i + 1,
			Address: addr,
			Weight:  w,
		}
	}

	lb := &LoadBalancer{
		backends:  backends,
		algorithm: algo,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/request", lb.handleRequest)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(fmt.Sprintf("lb listen: %v", err))
	}
	lb.listener = listener

	srv := &http.Server{Handler: mux}
	lb.server = srv

	go srv.Serve(listener)

	return lb, listener.Addr().String()
}

func (lb *LoadBalancer) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	lb.server.Shutdown(ctx)
}

func (lb *LoadBalancer) handleRequest(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var req ClientRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	backend := lb.pickBackend()
	if backend == nil {
		http.Error(w, "no backends", http.StatusServiceUnavailable)
		return
	}

	backend.Increment()
	defer backend.Decrement()

	start := time.Now()
	resp, err := forwardToBackend(backend, req)
	elapsed := time.Since(start)

	if err != nil {
		http.Error(w, "backend error", http.StatusBadGateway)
		return
	}

	resp.WaitTime = elapsed

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (lb *LoadBalancer) pickBackend() *Backend {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	switch lb.algorithm {
	case RoundRobin:
		return lb.roundRobin()
	case WeightedRoundRobin:
		return lb.weightedRoundRobin()
	case LeastConnections:
		return lb.leastConnections()
	}
	return lb.roundRobin()
}

func (lb *LoadBalancer) roundRobin() *Backend {
	if len(lb.backends) == 0 {
		return nil
	}
	b := lb.backends[lb.rrIndex%len(lb.backends)]
	lb.rrIndex++
	return b
}

func (lb *LoadBalancer) weightedRoundRobin() *Backend {
	if len(lb.backends) == 0 {
		return nil
	}
	for {
		b := lb.backends[lb.wrrIndex%len(lb.backends)]
		if lb.wrrCurrent < b.Weight {
			lb.wrrCurrent++
			return b
		}
		lb.wrrIndex++
		lb.wrrCurrent = 0
		if lb.wrrIndex >= len(lb.backends) {
			lb.wrrIndex = 0
		}
	}
}

func (lb *LoadBalancer) leastConnections() *Backend {
	if len(lb.backends) == 0 {
		return nil
	}
	var best *Backend
	for _, b := range lb.backends {
		if best == nil || b.ActiveConns() < best.ActiveConns() {
			best = b
		}
	}
	return best
}

func forwardToBackend(b *Backend, req ClientRequest) (*ClientResponse, error) {
	data, _ := json.Marshal(req)
	url := fmt.Sprintf("http://%s/process", b.Address)

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Post(url, "application/json", newReader(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var cr ClientResponse
	if err := json.Unmarshal(body, &cr); err != nil {
		return nil, err
	}
	return &cr, nil
}

type byteReader struct {
	data []byte
	pos  int
}

func newReader(data []byte) *byteReader { return &byteReader{data: data} }

func (br *byteReader) Read(p []byte) (int, error) {
	if br.pos >= len(br.data) {
		return 0, io.EOF
	}
	n := copy(p, br.data[br.pos:])
	br.pos += n
	return n, nil
}
