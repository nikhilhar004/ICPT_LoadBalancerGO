package server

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

	"loadbalancer/benchmark"
	"loadbalancer/loadbalancer"
)

type Server struct {
	ID          int
	Address     string
	TotalReqs   int64 // atomic
	TotalWaitMs int64 // atomic: sum of processing times in ms
	listener    net.Listener
	httpServer  *http.Server
	mu          sync.Mutex
}

type ServerStats = benchmark.ServerStats

func StartServers(n int, algo loadbalancer.Algorithm) ([]*Server, []string) {
	servers := make([]*Server, n)
	addrs := make([]string, n)

	for i := 0; i < n; i++ {
		s := &Server{ID: i + 1}

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(fmt.Sprintf("server listen: %v", err))
		}
		s.listener = listener
		s.Address = listener.Addr().String()

		mux := http.NewServeMux()
		srv := s
		mux.HandleFunc("/process", srv.handleProcess)
		mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})

		httpSrv := &http.Server{Handler: mux}
		s.httpServer = httpSrv
		go httpSrv.Serve(listener)

		servers[i] = s
		addrs[i] = s.Address
	}

	return servers, addrs
}

func StopServers(servers []*Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, s := range servers {
		s.httpServer.Shutdown(ctx)
	}
}

func CollectStats(servers []*Server) []ServerStats {
	stats := make([]ServerStats, len(servers))
	for i, s := range servers {
		total := atomic.LoadInt64(&s.TotalReqs)
		waitSum := atomic.LoadInt64(&s.TotalWaitMs)
		avg := 0.0
		if total > 0 {
			avg = float64(waitSum) / float64(total)
		}
		stats[i] = ServerStats{
			ServerID:  s.ID,
			TotalReqs: total,
			AvgWaitMs: avg,
		}
	}
	return stats
}

func (s *Server) handleProcess(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var req loadbalancer.ClientRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	start := time.Now()

	if req.Weight == 0 {
		time.Sleep(10 * time.Millisecond)
	} else {
		time.Sleep(50 * time.Millisecond)
	}

	elapsed := time.Since(start)
	elapsedMs := elapsed.Milliseconds()

	atomic.AddInt64(&s.TotalReqs, 1)
	atomic.AddInt64(&s.TotalWaitMs, elapsedMs)

	resp := loadbalancer.ClientResponse{
		WaitTime:    elapsed,
		ServerID:    s.ID,
		ProcessedBy: fmt.Sprintf("server-%d", s.ID),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}
