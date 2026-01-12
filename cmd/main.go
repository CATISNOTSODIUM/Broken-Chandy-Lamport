package main

import (
	"chandy-lamport/internal/model"
	"chandy-lamport/internal/simulation"
	"context"
	"os"
	"os/signal"
)

// Stop the process with Ctrl+C
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	defer func() {
		signal.Stop(c)
		cancel()
	}()

	go func() {
		select {
		case <-c:
			cancel()
		case <-ctx.Done():
		}
	}()

	cluster := model.CreateCluster(5, ctx)
	simulation.SimulateTraffic(&cluster)
	<-ctx.Done()
}
