// Command franz drives the Kafka listener (docs/KAFKA-COMPATIBILITY.md) with franz-go, for the
// numbers a change to crates/kafka is measured by (bench/kafka/compare.sh):
//
//	franz -mode max     -parts 16 -dur 10s     the most an acknowledged produce carries (MB/s)
//	franz -mode rate    -parts 16 -rate 25000  the ack latency at a fixed rate (p50, p99 ms)
//	franz -mode consume -parts 16 -count N     preload N records, then read them all (MB/s)
//
// Each run makes its own topic (CreateTopics is refused for a name that exists), 1 KiB records
// by default, acks=all, no compression, franz-go's idempotent producer.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

var (
	brokers = flag.String("brokers", "127.0.0.1:9092", "listener address")
	mode    = flag.String("mode", "max", "max | rate | consume")
	parts   = flag.Int("parts", 16, "partitions")
	size    = flag.Int("size", 1024, "record value bytes")
	dur     = flag.Duration("dur", 10*time.Second, "measured time (max, rate)")
	warm    = flag.Duration("warm", 2*time.Second, "unmeasured time before it")
	rate    = flag.Int("rate", 25000, "records a second (rate)")
	count   = flag.Int("count", 2_000_000, "records to preload (consume)")
	buffer  = flag.Int("buffer", 100_000, "records buffered by the client (max)")
	topic   = flag.String("topic", "", "topic (default: a new one)")
	user    = flag.String("user", "dev", "SASL user")
	pass    = flag.String("pass", "dev-kafka-token", "SASL password")
)

func die(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "franz:", err)
		os.Exit(1)
	}
}

func client(opts ...kgo.Opt) *kgo.Client {
	base := []kgo.Opt{
		kgo.SeedBrokers(*brokers),
		kgo.SASL(plain.Auth{User: *user, Pass: *pass}.AsMechanism()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(30 * time.Second),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	die(err)
	return cl
}

func create(cl *kgo.Client, name string) {
	req := kmsg.NewCreateTopicsRequest()
	t := kmsg.NewCreateTopicsRequestTopic()
	t.Topic, t.NumPartitions, t.ReplicationFactor = name, int32(*parts), 1
	req.Topics = append(req.Topics, t)
	req.TimeoutMillis = 10000
	resp, err := req.RequestWith(context.Background(), cl)
	die(err)
	if e := kerr.ErrorForCode(resp.Topics[0].ErrorCode); e != nil {
		die(e)
	}
}

func pct(xs []time.Duration, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return float64(xs[int(float64(len(xs)-1)*p)].Microseconds()) / 1000
}

func main() {
	flag.Parse()
	name := *topic
	if name == "" {
		name = fmt.Sprintf("b%d", time.Now().UnixNano()%1_000_000_000)
	}
	value := make([]byte, *size)
	for i := range value {
		value[i] = byte(i*7 + 3)
	}
	switch *mode {
	case "max":
		cl := client(kgo.MaxBufferedRecords(*buffer))
		defer cl.Close()
		create(cl, name)
		runMax(cl, name, value)
	case "rate":
		cl := client(kgo.MaxBufferedRecords(1_000_000))
		defer cl.Close()
		create(cl, name)
		runRate(cl, name, value)
	case "consume":
		cl := client(kgo.MaxBufferedRecords(*buffer))
		create(cl, name)
		preload(cl, name, value)
		cl.Close()
		runConsume(name)
	}
}

// runMax produces as fast as the client's buffer drains, and counts what is acknowledged.
func runMax(cl *kgo.Client, name string, value []byte) {
	var acked, failed atomic.Int64
	ctx := context.Background()
	start := time.Now()
	var mark time.Time
	var base int64
	i := 0
	for end := start.Add(*warm + *dur); time.Now().Before(end); {
		if mark.IsZero() && time.Since(start) >= *warm {
			mark, base = time.Now(), acked.Load()
		}
		r := &kgo.Record{Topic: name, Partition: int32(i % *parts), Value: value}
		i++
		cl.Produce(ctx, r, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
			} else {
				acked.Add(1)
			}
		})
	}
	n := acked.Load() - base
	el := time.Since(mark)
	die(cl.Flush(ctx))
	fmt.Printf("max parts=%d records_per_s=%.0f MB_per_s=%.1f failed=%d\n",
		*parts, float64(n)/el.Seconds(), float64(n)*float64(*size)/el.Seconds()/1e6, failed.Load())
}

// runRate sends at a fixed rate (open loop: a slow ack does not slow the sender).
func runRate(cl *kgo.Client, name string, value []byte) {
	var mu sync.Mutex
	var lat []time.Duration
	var failed atomic.Int64
	var wg sync.WaitGroup
	ctx := context.Background()
	start := time.Now()
	total := *warm + *dur
	tick := time.Second / time.Duration(*rate)
	if tick <= 0 {
		tick = 1
	}
	// (sent in 1 ms slices of rate/1000 records, so the loop is not bound by the timer)
	per := max(*rate/1000, 1)
	next := start
	for i := 0; time.Since(start) < total; {
		for k := 0; k < per; k++ {
			sent := time.Now()
			measured := sent.Sub(start) >= *warm
			r := &kgo.Record{Topic: name, Partition: int32(i % *parts), Value: value}
			i++
			wg.Add(1)
			cl.Produce(ctx, r, func(_ *kgo.Record, err error) {
				defer wg.Done()
				if err != nil {
					failed.Add(1)
					return
				}
				if measured {
					d := time.Since(sent)
					mu.Lock()
					lat = append(lat, d)
					mu.Unlock()
				}
			})
		}
		next = next.Add(time.Duration(per) * time.Second / time.Duration(*rate))
		if d := time.Until(next); d > 0 {
			time.Sleep(d)
		}
	}
	wg.Wait()
	fmt.Printf("rate target=%d parts=%d acked=%d p50_ms=%.2f p99_ms=%.2f failed=%d\n",
		*rate, *parts, len(lat), pct(lat, 0.5), pct(lat, 0.99), failed.Load())
}

func preload(cl *kgo.Client, name string, value []byte) {
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < *count; i++ {
		wg.Add(1)
		cl.Produce(ctx, &kgo.Record{Topic: name, Partition: int32(i % *parts), Value: value},
			func(_ *kgo.Record, err error) {
				die(err)
				wg.Done()
			})
	}
	wg.Wait()
}

// runConsume reads every partition from its start, and times it.
func runConsume(name string) {
	offs := map[int32]kgo.Offset{}
	for p := 0; p < *parts; p++ {
		offs[int32(p)] = kgo.NewOffset().AtStart()
	}
	cl := client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{name: offs}),
		kgo.FetchMaxBytes(50<<20), kgo.FetchMaxPartitionBytes(8<<20))
	defer cl.Close()
	var got, bytes int
	start := time.Now()
	for got < *count {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		f := cl.PollFetches(ctx)
		cancel()
		die(f.Err0())
		f.EachRecord(func(r *kgo.Record) { got++; bytes += len(r.Value) })
	}
	el := time.Since(start)
	fmt.Printf("consume parts=%d records=%d MB_per_s=%.1f\n", *parts, got, float64(bytes)/el.Seconds()/1e6)
}
