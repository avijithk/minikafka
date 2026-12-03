// Command exchange runs the MiniKafka demo application: a small stock exchange whose every moving part goes through MiniKafka.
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
)

//go:embed dashboard.html
var dashboard []byte

func main() {
	addr := flag.String("addr", "localhost:8080", "where to serve the dashboard")
	brokers := flag.Int("brokers", 3, "number of brokers")
	engines := flag.Int("engines", 3, "matching engines at the start")
	settlers := flag.Int("settlers", 2, "settlement workers at the start")
	rate := flag.Int("rate", 40, "orders per second from the simulated traders")
	dir := flag.String("dir", "", "data directory (default: a fresh temporary one, removed on exit)")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "minikafka-exchange-*")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(d)
		*dir = d
	}
	x, err := Start(*dir, *brokers, *engines, *settlers, *rate)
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
		json.NewEncoder(w).Encode(x.Snapshot())
	})
	mux.HandleFunc("POST /api/action", func(w http.ResponseWriter, r *http.Request) {
		var req action
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := act(x, req); err != nil {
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
	fmt.Printf("MiniKafka exchange: open http://%s\n", *addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Print(err)
	}
	x.Close()
}

type action struct {
	Action string `json:"action"`
	ID     int    `json:"id"`
	Symbol string `json:"symbol"`
	Buy    bool   `json:"buy"`
	Qty    int64  `json:"qty"`
	Price  int64  `json:"price"`
}

// act runs one dashboard button.
func act(x *Exchange, a action) error {
	switch a.Action {
	case "kill-broker":
		return x.KillBroker(a.ID)
	case "restart-broker":
		return x.RestartBroker(a.ID)
	case "isolate-broker":
		return x.IsolateBroker(a.ID)
	case "kill-leader":
		return x.KillLeader(a.ID)
	case "isolate-leader":
		return x.IsolateLeader(a.ID)
	case "heal":
		x.Heal()
	case "kill-controller":
		x.KillController()
	case "restart-controller":
		return x.RestartController()
	case "kill-engine":
		return x.KillEngine(a.ID)
	case "isolate-engine":
		return x.IsolateEngine(a.ID)
	case "add-engine":
		x.AddEngine()
	case "kill-settler":
		return x.KillSettler(a.ID)
	case "add-settler":
		x.AddSettler()
	case "set-rate":
		x.SetRate(a.ID)
	case "order":
		return x.PlaceOrder(a.Symbol, a.Buy, a.Qty, a.Price)
	default:
		return fmt.Errorf("unknown action %q", a.Action)
	}
	return nil
}
