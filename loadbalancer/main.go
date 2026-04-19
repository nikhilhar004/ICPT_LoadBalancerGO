package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"loadbalancer/benchmark"
	"loadbalancer/client"
	"loadbalancer/loadbalancer"
	"loadbalancer/server"
)

func main() {
	numServers := 3
	numClients := 4
	requestsPerClient := 10

	if len(os.Args) > 1 {
		if n, err := strconv.Atoi(os.Args[1]); err == nil {
			numServers = n
		}
	}
	if len(os.Args) > 2 {
		if n, err := strconv.Atoi(os.Args[2]); err == nil {
			numClients = n
		}
	}
	if len(os.Args) > 3 {
		if n, err := strconv.Atoi(os.Args[3]); err == nil {
			requestsPerClient = n
		}
	}

	fmt.Printf("Servers: %d | Clients: %d | Requests/Client: %d\n\n", numServers, numClients, requestsPerClient)

	algorithms := []loadbalancer.Algorithm{
		loadbalancer.RoundRobin,
		loadbalancer.WeightedRoundRobin,
		loadbalancer.LeastConnections,
	}
	names := []string{"Round Robin", "Weighted Round Robin", "Least Connections"}

	results := make([]benchmark.Result, 0, len(algorithms))

	for i, algo := range algorithms {
		fmt.Printf("Running: %s \n", names[i])

		servers, serverAddrs := server.StartServers(numServers, algo)
		time.Sleep(100 * time.Millisecond)

		lb, lbAddr := loadbalancer.Start(serverAddrs, algo)
		time.Sleep(100 * time.Millisecond)

		result := client.RunClients(numClients, requestsPerClient, lbAddr, names[i])
		results = append(results, result)

		serverStats := server.CollectStats(servers)
		result.ServerStats = serverStats

		fmt.Printf("  Total time:    %v\n", result.TotalDuration.Round(time.Millisecond))
		fmt.Printf("  Avg wait/req:  %v\n", result.AvgWaitTime.Round(time.Millisecond))
		fmt.Printf("  Throughput:    %.2f req/s\n\n", result.Throughput)

		lb.Stop()
		server.StopServers(servers)
		time.Sleep(200 * time.Millisecond)
	}

	benchmark.PrintComparison(results)
}
