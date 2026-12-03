package main

import "sort"

// Order is a limit order, as the gateway writes it to the "orders" topic.
type Order struct {
	ID     string `json:"id"`
	Trader string `json:"trader"`
	Symbol string `json:"symbol"`
	Buy    bool   `json:"buy"`
	Qty    int64  `json:"qty"`
	Price  int64  `json:"price"`
}

// Trade is one fill, as a matching engine writes it to the "trades" topic.
type Trade struct {
	ID        string `json:"id"`
	Symbol    string `json:"symbol"`
	Buyer     string `json:"buyer"`
	Seller    string `json:"seller"`
	Qty       int64  `json:"qty"`
	Price     int64  `json:"price"`
	SrcOffset int64  `json:"src"`
	Fill      int    `json:"fill"`
}

type resting struct {
	order Order
	left  int64
	seq   int64
}

// Book is one stock's order book with price-time priority.
type Book struct {
	bids, asks []*resting
	seq        int64
}

// maxDepth bounds each side; the worst-priced orders beyond it expire.
const maxDepth = 100

// Add matches an order against the book and rests what's left.
func (b *Book) Add(o Order) []Trade {
	left := o.Qty
	var fills []Trade
	opp := &b.asks
	if !o.Buy {
		opp = &b.bids
	}
	for left > 0 && len(*opp) > 0 {
		best := (*opp)[0]
		if (o.Buy && best.order.Price > o.Price) || (!o.Buy && best.order.Price < o.Price) {
			break
		}
		q := min(left, best.left)
		t := Trade{Symbol: o.Symbol, Qty: q, Price: best.order.Price}
		if o.Buy {
			t.Buyer, t.Seller = o.Trader, best.order.Trader
		} else {
			t.Buyer, t.Seller = best.order.Trader, o.Trader
		}
		fills = append(fills, t)
		left -= q
		best.left -= q
		if best.left == 0 {
			*opp = (*opp)[1:]
		}
	}
	if left > 0 {
		b.seq++
		r := &resting{order: o, left: left, seq: b.seq}
		side := &b.bids
		better := func(x, y *resting) bool { return x.order.Price > y.order.Price }
		if !o.Buy {
			side = &b.asks
			better = func(x, y *resting) bool { return x.order.Price < y.order.Price }
		}
		i := sort.Search(len(*side), func(i int) bool { return better(r, (*side)[i]) })
		*side = append(*side, nil)
		copy((*side)[i+1:], (*side)[i:])
		(*side)[i] = r
		if len(*side) > maxDepth {
			*side = (*side)[:maxDepth]
		}
	}
	return fills
}

// Level is one price level of the book, for the dashboard.
type Level struct {
	Price int64 `json:"price"`
	Qty   int64 `json:"qty"`
}

// Depth returns up to n price levels per side, best first.
func (b *Book) Depth(n int) (bids, asks []Level) {
	agg := func(side []*resting) []Level {
		var out []Level
		for _, r := range side {
			if k := len(out); k > 0 && out[k-1].Price == r.order.Price {
				out[k-1].Qty += r.left
				continue
			}
			if len(out) == n {
				break
			}
			out = append(out, Level{r.order.Price, r.left})
		}
		return out
	}
	return agg(b.bids), agg(b.asks)
}

// Crossed reports whether the best bid is at or above the best ask, which a correct matching engine never leaves behind.
func (b *Book) Crossed() bool {
	return len(b.bids) > 0 && len(b.asks) > 0 && b.bids[0].order.Price >= b.asks[0].order.Price
}
