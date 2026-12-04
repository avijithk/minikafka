package main

import (
	"math"
	"math/rand"
	"sync"
	"time"
)

// Vitals is one bedside-monitor reading.
type Vitals struct {
	Bed  int       `json:"bed"`
	Seq  int64     `json:"seq"`
	At   time.Time `json:"at"`
	HR   float64   `json:"hr"`
	SpO2 float64   `json:"spo2"`
	RR   float64   `json:"rr"`
	SBP  float64   `json:"sbp"`
}

// Score is a simplified early-warning score (after NEWS2): 0 is normal, AlarmScore and above pages a nurse.
func (v Vitals) Score() int {
	band := func(x float64, bands ...[3]float64) int {
		for _, b := range bands {
			if x >= b[0] && x < b[1] {
				return int(b[2])
			}
		}
		return 0
	}
	inf := math.Inf(1)
	return band(v.SpO2, [3]float64{0, 92, 3}, [3]float64{92, 94, 2}, [3]float64{94, 96, 1}) +
		band(v.HR, [3]float64{0, 41, 3}, [3]float64{91, 111, 1}, [3]float64{111, 131, 2}, [3]float64{131, inf, 3}) +
		band(v.RR, [3]float64{0, 9, 3}, [3]float64{21, 25, 2}, [3]float64{25, inf, 3}) +
		band(v.SBP, [3]float64{0, 91, 3}, [3]float64{91, 101, 2}, [3]float64{101, 111, 1})
}

const (
	AlarmScore = 7 // a reading scoring this or more raises an alarm
	ClearScore = 4 // a bed in alarm clears once it scores this or less
)

type patient struct {
	base      Vitals
	episodeAt time.Time
	seq       int64
}

// Ward simulates the patients in an ICU: steady vitals with noise, and deterioration episodes (oxygen falls, heart and breathing race, pressure drops) that should page a nurse.
type Ward struct {
	mu       sync.Mutex
	rng      *rand.Rand
	patients []*patient
}

func NewWard(beds int, seed int64) *Ward {
	w := &Ward{rng: rand.New(rand.NewSource(seed))}
	for i := range beds {
		w.patients = append(w.patients, &patient{base: Vitals{
			Bed: i, HR: 68 + w.rng.Float64()*14, SpO2: 97 + w.rng.Float64()*2, RR: 13 + w.rng.Float64()*4, SBP: 118 + w.rng.Float64()*14,
		}})
	}
	return w
}

// episodeLen is how long a deterioration lasts: about 2 s of decline, 5 s at its worst, then recovery.
const episodeLen = 10 * time.Second

// Deteriorate starts an episode for bed (or a random stable bed if bed < 0) and returns which bed.
func (w *Ward) Deteriorate(bed int, now time.Time) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if bed < 0 {
		var free []int
		for i, p := range w.patients {
			if now.Sub(p.episodeAt) > episodeLen+3*time.Second {
				free = append(free, i)
			}
		}
		if len(free) == 0 {
			return -1
		}
		bed = free[w.rng.Intn(len(free))]
	}
	w.patients[bed].episodeAt = now
	return bed
}

// Sample returns one reading per bed at time now.
func (w *Ward) Sample(now time.Time) []Vitals {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]Vitals, len(w.patients))
	for i, p := range w.patients {
		sev := severity(now.Sub(p.episodeAt))
		n := func(s float64) float64 { return w.rng.NormFloat64() * s }
		p.seq++
		out[i] = Vitals{
			Bed: i, Seq: p.seq, At: now,
			HR:   p.base.HR + sev*52 + n(1.5),
			SpO2: min(100, p.base.SpO2-sev*12+n(0.4)),
			RR:   p.base.RR + sev*14 + n(0.7),
			SBP:  p.base.SBP - sev*38 + n(2),
		}
	}
	return out
}

// severity ramps 0→1 over 2 s, holds for 5 s, then eases back to 0 over 3 s.
func severity(d time.Duration) float64 {
	s := d.Seconds()
	switch {
	case s < 0 || s > episodeLen.Seconds():
		return 0
	case s < 2:
		return s / 2
	case s < 7:
		return 1
	default:
		return (episodeLen.Seconds() - s) / 3
	}
}
