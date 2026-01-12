package main

import (
	"chandy-lamport/internal/model"
	"chandy-lamport/internal/simulation"
	"context"
	"log"
	"os"
	"os/signal"
	"time"
)

var logFileName string = "sample.log"

// Stop the process with Ctrl+C
func main() {
	file, err := os.OpenFile(logFileName, os.O_CREATE|os.O_WRONLY, 0666)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	log.SetOutput(file)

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

	time.Sleep(time.Second)

	<-ctx.Done()
}
