// Command mk is a small command-line client for a MiniKafka cluster.
//
//	mk create   TOPIC PARTITIONS REPLICATION
//	mk describe TOPIC
//	mk produce  TOPIC            (one message per line of stdin)
//	mk consume  TOPIC PARTITION  (prints committed messages; Ctrl-C to stop)
//
// Flags (before the command): -controller host:port, -acks all|leader,
// -key K (key for every produced message), -from N (consume start offset).
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/transport"
)

func main() {
	ctlAddr := flag.String("controller", "localhost:9000", "controller address")
	acks := flag.String("acks", "all", "produce acks: all or leader")
	key := flag.String("key", "", "key for produced messages (empty = round-robin)")
	from := flag.Int64("from", 0, "offset to start consuming at")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: mk [flags] create|describe|produce|consume ...")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) < 2 {
		flag.Usage()
		os.Exit(2)
	}

	caller := transport.NewTCPCaller(2 * time.Second)
	defer caller.Close()
	cl := client.New(client.Config{Controller: *ctlAddr, Caller: caller})
	topic := args[1]

	switch args[0] {
	case "create":
		if len(args) != 4 {
			log.Fatal("usage: mk create TOPIC PARTITIONS REPLICATION")
		}
		parts, rf := atoi(args[2]), atoi(args[3])
		if err := cl.CreateTopic(topic, int32(parts), int32(rf)); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("created %s with %d partitions, replication %d\n", topic, parts, rf)

	case "describe":
		parts, err := cl.Describe(topic)
		if err != nil {
			log.Fatal(err)
		}
		for _, p := range parts {
			fmt.Printf("partition %d: leader %d (epoch %d) replicas %v ISR %v\n",
				p.Partition, p.Leader, p.LeaderEpoch, p.Replicas, p.ISR)
		}

	case "produce":
		a := broker.AcksAll
		if *acks == "leader" {
			a = broker.AcksLeader
		}
		p := cl.NewProducer(a)
		var k []byte
		if *key != "" {
			k = []byte(*key)
		}
		in := bufio.NewScanner(os.Stdin)
		for in.Scan() {
			part, off, err := p.Send(topic, k, []byte(in.Text()))
			if err != nil {
				log.Fatal(err)
			}
			fmt.Printf("-> partition %d offset %d\n", part, off)
		}

	case "consume":
		if len(args) != 3 {
			log.Fatal("usage: mk consume TOPIC PARTITION")
		}
		k := cl.NewConsumer(topic, int32(atoi(args[2])), *from)
		for {
			recs, err := k.Poll()
			if err != nil {
				log.Fatal(err)
			}
			for _, r := range recs {
				fmt.Printf("%d: %s\n", r.Offset, r.Value)
			}
		}

	default:
		flag.Usage()
		os.Exit(2)
	}
}

func atoi(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		log.Fatalf("not a number: %q", s)
	}
	return n
}
