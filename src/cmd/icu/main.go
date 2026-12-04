// Command icu runs the MiniKafka demo: two identical ICU monitoring pipelines, one on a classic cluster and one on a cluster that predicts gray failures, racing to get deterioration alarms to the nurse.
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
	"sync"
	"syscall"
	"time"

	"minikafka/controller"
)

//go:embed dashboard.html
var dashboard []byte

// sampleEvery is how often each bedside monitor takes a reading.
const sampleEvery = 250 * time.Millisecond

// Demo drives one simulated ward into two hospitals so both see exactly the same patients.
type Demo struct {
	ward      *Ward
	hospitals []*Hospital
	every     time.Duration

	mu      sync.Mutex
	auto    bool
	fault   string
	broker  int
	faultAt time.Time
	log     []EventView
}

func main() {
	addr := flag.String("addr", "localhost:8080", "where to serve the dashboard")
	beds := flag.Int("beds", 12, "patients in the ward")
	every := flag.Duration("every", 6*time.Second, "how often a patient deteriorates while auto mode is on")
	dir := flag.String("dir", "", "data directory (default: a fresh temporary one, removed on exit)")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "minikafka-icu-*")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(d)
		*dir = d
	}
	d := &Demo{ward: NewWard(*beds, 1), every: *every, auto: true, fault: "none", broker: 1}
	for _, predictive := range []bool{false, true} {
		name := map[bool]string{false: "classic", true: "predictive"}[predictive]
		h, err := OpenHospital(*dir, name, predictive, *beds)
		if err != nil {
			log.Fatal(err)
		}
		defer h.Close()
		d.hospitals = append(d.hospitals, h)
	}
	stop := make(chan struct{})
	go d.run(stop)
	defer close(stop)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(d.Snapshot())
	})
	mux.HandleFunc("POST /api/action", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Action string `json:"action"`
			Broker int    `json:"broker"`
			Bed    int    `json:"bed"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := d.Act(req.Action, req.Broker, req.Bed); err != nil {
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
	fmt.Printf("MiniKafka ICU demo: open http://%s\n", *addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Print(err)
	}
}

// run takes a reading from every bed each sampleEvery, hands it to both hospitals, and starts a deterioration every d.every while auto mode is on.
func (d *Demo) run(stop chan struct{}) {
	t := time.NewTicker(sampleEvery)
	defer t.Stop()
	next := time.Now().Add(3 * time.Second)
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			d.mu.Lock()
			auto := d.auto
			d.mu.Unlock()
			if auto && now.After(next) {
				if bed := d.ward.Deteriorate(-1, now); bed >= 0 {
					d.note("bed %d starts deteriorating", bed+1)
				}
				next = now.Add(d.every)
			}
			for _, v := range d.ward.Sample(now) {
				for _, h := range d.hospitals {
					h.Record(v)
				}
			}
		}
	}
}

func (d *Demo) note(format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.log = append(d.log, EventView{time.Now(), fmt.Sprintf(format, args...)})
	if len(d.log) > 30 {
		d.log = d.log[1:]
	}
}

// Act handles a button on the dashboard.
func (d *Demo) Act(action string, broker, bed int) error {
	switch action {
	case "deteriorate":
		if d.ward.Deteriorate(bed, time.Now()) < 0 {
			return fmt.Errorf("every bed is already deteriorating")
		}
		d.note("bed %d starts deteriorating", bed+1)
		return nil
	case "auto":
		d.mu.Lock()
		d.auto = !d.auto
		d.mu.Unlock()
		return nil
	}
	if broker < 1 || broker > 3 {
		return fmt.Errorf("no broker %d", broker)
	}
	d.mu.Lock()
	if d.fault != "none" && action != "heal" {
		d.mu.Unlock()
		return fmt.Errorf("heal the current fault first")
	}
	d.mu.Unlock()
	for _, h := range d.hospitals {
		if err := h.Fault(action, controller.BrokerID(broker)); err != nil {
			return err
		}
	}
	d.mu.Lock()
	if action == "heal" {
		d.fault = "none"
	} else {
		d.fault, d.broker = action, broker
	}
	d.faultAt = time.Now()
	d.mu.Unlock()
	d.note("%s on broker %d (both hospitals)", map[string]string{
		"disk": "slow disk", "cpu": "overloaded CPU", "lossy": "lossy network card", "stalls": "stalling disk", "crash": "crash", "heal": "healed everything",
	}[action], broker)
	return nil
}

// DemoView is the whole dashboard state.
type DemoView struct {
	Now       time.Time      `json:"now"`
	Auto      bool           `json:"auto"`
	Fault     string         `json:"fault"`
	Broker    int            `json:"broker"`
	FaultAt   time.Time      `json:"faultAt"`
	Log       []EventView    `json:"log"`
	Hospitals []HospitalView `json:"hospitals"`
}

func (d *Demo) Snapshot() DemoView {
	var hs []HospitalView
	for _, h := range d.hospitals {
		hs = append(hs, h.Snapshot())
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return DemoView{time.Now(), d.auto, d.fault, d.broker, d.faultAt, append([]EventView(nil), d.log...), hs}
}
