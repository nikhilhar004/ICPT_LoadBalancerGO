package benchmark

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

type ServerStats struct {
	ServerID  int
	TotalReqs int64
	AvgWaitMs float64
}

type Result struct {
	Algorithm      string
	TotalDuration  time.Duration
	AvgWaitTime    time.Duration
	AvgNetOverhead time.Duration
	Throughput     float64
	TotalRequests  int
	ServerStats    []ServerStats
}

func PrintComparison(results []Result) {

	sorted := make([]Result, len(results))
	copy(sorted, results)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].AvgNetOverhead < sorted[j].AvgNetOverhead
	})

	fmt.Printf("\n%-22s  %12s  %12s  %12s  %10s  %s\n",
		"Algorithm", "Total Time", "Avg Wait", "Avg Overhead", "Req/s", "Rank")
	fmt.Println(strings.Repeat("─", 80))

	for rank, r := range sorted {
		medal := []string{"1st", "2nd", "3rd"}[rank]
		fmt.Printf("%-22s  %12s  %12s  %12s  %10.2f  %s\n",
			r.Algorithm,
			r.TotalDuration.Round(time.Millisecond),
			r.AvgWaitTime.Round(time.Millisecond),
			r.AvgNetOverhead.Round(time.Millisecond),
			r.Throughput,
			medal,
		)
	}

	fmt.Println(strings.Repeat("─", 80))

	winner := sorted[0]
	fmt.Printf("\n🏆 Best Algorithm in this instance: %s\n", winner.Algorithm)
	fmt.Printf("   Lowest avg client overhead: %v\n", winner.AvgNetOverhead.Round(time.Millisecond))
	fmt.Printf("   (overhead = total round-trip time minus built-in server processing delay)\n")

	fmt.Println("\nServer Load Distribution: ")
	for _, r := range results {
		fmt.Printf("\n  [%s]\n", r.Algorithm)
		if len(r.ServerStats) == 0 {
			fmt.Println("  (no stats collected)")
			continue
		}
		for _, s := range r.ServerStats {
			bar := strings.Repeat("█", int(s.TotalReqs))
			fmt.Printf("    Server %d: %3d reqs  avg %.1fms  %s\n",
				s.ServerID, s.TotalReqs, s.AvgWaitMs, bar)
		}
	}

	fmt.Println()
	fmt.Println("  Avg Wait     = total round-trip time seen by the client")
	fmt.Println("  Avg Overhead = Avg Wait minus the simulated server processing time")
	fmt.Println("                 This is the pure cost of load balancing (LB + network)")
	fmt.Println("  Lower overhead = better load balancer efficiency")
}
