// Command broker runs one MiniKafka broker over TCP. Every broker and the
// controller must be given the same -brokers list.
//
//	go run ./cmd/broker -id 1 -dir data/b1 -controller localhost:9000 \
//	    -brokers 1=localhost:9001,2=localhost:9002,3=localhost:9003
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"minikafka/broker"
	"minikafka/controller"
	"minikafka/transport"
)

func main() {
	id := flag.Int("id", 0, "this broker's ID (must be in -brokers)")
	dir := flag.String("dir", "", "directory for partition logs (default data/b<id>)")
	ctlAddr := flag.String("controller", "localhost:9000", "controller address")
	brokers := flag.String("brokers", "", "every broker as id=host:port, comma separated")
	lag := flag.Duration("lag", 2*time.Second, "drop followers from the ISR after this much lag")
	noSync := flag.Bool("nosync", false, "skip fsync (benchmarks only; NOT crash-safe)")
	verbose := flag.Bool("v", false, "log leadership changes")
	flag.Parse()

	peers, err := parseBrokers(*brokers)
	if err != nil {
		log.Fatal(err)
	}
	me := controller.BrokerID(*id)
	addr, ok := peers[me]
	if !ok {
		log.Fatalf("broker id %d is not in -brokers", *id)
	}
	if *dir == "" {
		*dir = fmt.Sprintf("data/b%d", *id)
	}

	cfg := broker.Config{
		ID:         me,
		Dir:        *dir,
		Controller: *ctlAddr,
		Peers:      peers,
		Caller:     transport.NewTCPCaller(2 * time.Second),
		LagTimeout: *lag,
		NoSync:     *noSync,
	}
	if *verbose {
		cfg.Logf = log.Printf
	}
	b, err := broker.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	// Listen on every interface at the port from our -brokers entry.
	_, port, _ := strings.Cut(addr, ":")
	ln, err := transport.ListenTCP(":"+port, broker.ServiceName, broker.NewService(b))
	if err != nil {
		log.Fatal(err)
	}
	b.Start()
	log.Printf("broker %d listening on %s, data in %s", me, ln.Addr(), *dir)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ln.Close()
	b.Close()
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
