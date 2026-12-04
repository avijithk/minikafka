// Command controller runs the MiniKafka controller over TCP.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"minikafka/controller"
	"minikafka/transport"
)

func main() {
	addr := flag.String("addr", ":9000", "address to listen on")
	dir := flag.String("dir", "data/controller", "directory for the controller log")
	brokers := flag.String("brokers", "", "every broker as id=host:port, comma separated")
	session := flag.Duration("session", 6*time.Second, "broker session timeout")
	predictive := flag.Bool("predictive", false, "move leadership off brokers that are alive but much slower or lossier than their peers")
	flag.Parse()

	addrs, err := parseBrokers(*brokers)
	if err != nil {
		log.Fatal(err)
	}
	c, err := controller.Open(controller.Config{Dir: *dir, Brokers: addrs, SessionTimeout: *session, Detector: controller.DetectorConfig{Predictive: *predictive}})
	if err != nil {
		log.Fatal(err)
	}
	ln, err := transport.ListenTCP(*addr, controller.ServiceName, controller.NewService(c))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go c.Run(ctx)
	log.Printf("controller listening on %s, %d brokers", ln.Addr(), len(addrs))

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	cancel()
	ln.Close()
	c.Close()
}

// parseBrokers turns "1=host:port,2=host:port" into a map.
func parseBrokers(s string) (map[controller.BrokerID]string, error) {
	out := make(map[controller.BrokerID]string)
	for _, part := range strings.Split(s, ",") {
		idStr, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.Atoi(idStr)
		if !ok || err != nil || addr == "" {
			return nil, fmt.Errorf("bad -brokers entry %q (want id=host:port)", part)
		}
		out[controller.BrokerID(id)] = addr
	}
	return out, nil
}
