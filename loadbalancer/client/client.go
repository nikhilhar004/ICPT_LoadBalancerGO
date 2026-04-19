package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"loadbalancer/benchmark"
	"loadbalancer/loadbalancer"
)

type RequestRecord struct {
	ClientID    int
	RequestNum  int
	Weight      int
	TotalTime   time.Duration
	ServerWait  time.Duration
	NetOverhead time.Duration
	ServerID    int
}

func RunClients(numClients, requestsPerClient int, lbAddr, algoName string) benchmark.Result {
	var wg sync.WaitGroup
	recordCh := make(chan RequestRecord, numClients*requestsPerClient)

	overallStart := time.Now()

	for i := 1; i <= numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			runClient(clientID, requestsPerClient, lbAddr, recordCh)
		}(i)
	}

	wg.Wait()
	close(recordCh)

	totalDuration := time.Since(overallStart)

	var records []RequestRecord
	var totalWait, totalOverhead time.Duration

	for rec := range recordCh {
		records = append(records, rec)
		totalWait += rec.TotalTime
		totalOverhead += rec.NetOverhead
	}

	total := len(records)
	avgWait := time.Duration(0)
	avgOverhead := time.Duration(0)
	if total > 0 {
		avgWait = totalWait / time.Duration(total)
		avgOverhead = totalOverhead / time.Duration(total)
	}

	throughput := float64(total) / totalDuration.Seconds()

	return benchmark.Result{
		Algorithm:      algoName,
		TotalDuration:  totalDuration,
		AvgWaitTime:    avgWait,
		AvgNetOverhead: avgOverhead,
		Throughput:     throughput,
		TotalRequests:  total,
	}
}

func runClient(clientID, numRequests int, lbAddr string, out chan<- RequestRecord) {
	httpClient := &http.Client{Timeout: 30 * time.Second}
	url := fmt.Sprintf("http://%s/request", lbAddr)

	for i := 1; i <= numRequests; i++ {
		weight := rand.Intn(2) // 0 or 1

		req := loadbalancer.ClientRequest{Weight: weight}
		data, _ := json.Marshal(req)

		clientStart := time.Now()
		resp, err := httpClient.Post(url, "application/json", bytes.NewReader(data))
		roundTrip := time.Since(clientStart)

		if err != nil {
			fmt.Printf("[Client %d] req %d error: %v\n", clientID, i, err)
			continue
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		var cr loadbalancer.ClientResponse
		json.Unmarshal(body, &cr)

		netOverhead := roundTrip - cr.WaitTime
		if netOverhead < 0 {
			netOverhead = 0
		}

		out <- RequestRecord{
			ClientID:    clientID,
			RequestNum:  i,
			Weight:      weight,
			TotalTime:   roundTrip,
			ServerWait:  cr.WaitTime,
			NetOverhead: netOverhead,
			ServerID:    cr.ServerID,
		}
	}
}
