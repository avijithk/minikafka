// Command demo runs the MiniKafka demonstration: a live order pipeline
// with a web dashboard.
//
//	go run ./cmd/demo            # then open http://localhost:8080
//	go run ./cmd/demo -addr :9000 -brokers 5 -workers 4 -rate 80
//
// A fake store sends orders into the "orders" topic (6 partitions, 3
// copies each) with an idempotent producer, keyed by customer. A consumer
// group of workers adds up revenue by region, committing every -commit.
// The whole cluster runs in this process on the simulated network, so the
// dashboard's buttons can crash brokers, cut them off, crash the
// controller, and crash or add workers, while it shows each partition's
// leader and ISR, which worker owns which partition, and whether
// "orders sent" and "orders processed" still match.
//
// Workers are at-least-once: after a crash or rebalance, orders processed
// since the last commit are delivered again. The dashboard counts each
// order once (by order ID) and shows redeliveries separately, so
// "missing" going back to 0 shows that nothing acknowledged was lost.
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

//go:embed dashboard.html
var dashboard []byte

func main() {
	addr := flag.String("addr", "localhost:8080", "where to serve the dashboard")
	brokers := flag.Int("brokers", 3, "number of brokers")
	workers := flag.Int("workers", 3, "workers in the consumer group at the start")
	rate := flag.Int("rate", 40, "orders per second")
	commitEvery := flag.Duration("commit", time.Second, "how often workers commit their offsets")
	dir := flag.String("dir", "", "data directory (default: a fresh temporary one, removed on exit)")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "minikafka-demo-*")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(d)
		*dir = d
	}
	p, err := StartPipeline(*dir, *brokers, *workers, *rate, *commitEvery)
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(p.Snapshot())
	})
	mux.HandleFunc("POST /api/action", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Action string `json:"action"`
			ID     int    `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := act(p, req.Action, req.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		srv.Close()
	}()
	fmt.Printf("MiniKafka demo: open http://%s\n", *addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Print(err)
	}
	p.Close()
}

// act runs one dashboard button.
func act(p *Pipeline, action string, id int) error {
	switch action {
	case "kill-broker":
		return p.KillBroker(id)
	case "restart-broker":
		return p.RestartBroker(id)
	case "isolate-broker":
		return p.IsolateBroker(id)
	case "isolate-leader":
		return p.IsolateLeader(id)
	case "heal":
		p.Heal()
	case "kill-controller":
		p.KillController()
	case "restart-controller":
		return p.RestartController()
	case "kill-worker":
		return p.KillWorker(id)
	case "add-worker":
		p.AddWorker()
	case "set-rate":
		p.SetRate(id)
	default:
		return fmt.Errorf("unknown action %q", action)
	}
	return nil
}
