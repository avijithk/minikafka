package main

import (
	"math/rand"
	"reflect"
	"testing"
)

func TestBookPriceTimePriority(t *testing.T) {
	var b Book
	b.Add(Order{Trader: "s1", Symbol: "X", Qty: 10, Price: 101})
	b.Add(Order{Trader: "s2", Symbol: "X", Qty: 10, Price: 100})
	b.Add(Order{Trader: "s3", Symbol: "X", Qty: 10, Price: 100})
	fills := b.Add(Order{Trader: "b", Symbol: "X", Buy: true, Qty: 25, Price: 101})
	want := []Trade{
		{Symbol: "X", Buyer: "b", Seller: "s2", Qty: 10, Price: 100},
		{Symbol: "X", Buyer: "b", Seller: "s3", Qty: 10, Price: 100},
		{Symbol: "X", Buyer: "b", Seller: "s1", Qty: 5, Price: 101},
	}
	if !reflect.DeepEqual(fills, want) {
		t.Fatalf("fills %+v\nwant  %+v", fills, want)
	}
	bids, asks := b.Depth(5)
	if len(bids) != 0 || !reflect.DeepEqual(asks, []Level{{101, 5}}) {
		t.Fatalf("depth bids %v asks %v", bids, asks)
	}
	if fills := b.Add(Order{Trader: "b2", Symbol: "X", Buy: true, Qty: 3, Price: 99}); len(fills) != 0 {
		t.Fatalf("non-crossing order traded: %+v", fills)
	}
	if b.Crossed() {
		t.Fatal("book crossed")
	}
}

// Replaying the same orders gives the same trades and the same book.
func TestBookIsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var orders []Order
	for i := 0; i < 5000; i++ {
		orders = append(orders, Order{
			Trader: string(rune('a' + rng.Intn(5))), Symbol: "X", Buy: rng.Intn(2) == 0,
			Qty: int64(1 + rng.Intn(50)), Price: int64(9800 + rng.Intn(400)),
		})
	}
	run := func() ([]Trade, []Level, []Level) {
		var b Book
		var all []Trade
		for _, o := range orders {
			all = append(all, b.Add(o)...)
			if b.Crossed() {
				t.Fatal("book crossed")
			}
		}
		bids, asks := b.Depth(10)
		return all, bids, asks
	}
	t1, b1, a1 := run()
	t2, b2, a2 := run()
	if len(t1) == 0 || !reflect.DeepEqual(t1, t2) || !reflect.DeepEqual(b1, b2) || !reflect.DeepEqual(a1, a2) {
		t.Fatal("replay gave a different result")
	}
	var bought, sold int64
	for _, tr := range t1 {
		bought += tr.Qty
		sold += tr.Qty
	}
	if bought != sold {
		t.Fatal("unbalanced fills")
	}
}
