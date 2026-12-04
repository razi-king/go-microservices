package events

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaBus implements Publisher and Subscriber on Apache Kafka using the
// pure-Go segmentio/kafka-go client (no C library needed, so the Docker image
// stays tiny and static).
type KafkaBus struct {
	brokers []string
	writer  *kafka.Writer
	dialer  *kafka.Dialer // used by readers; carries the same TLS/SASL as the writer
}

// NewKafka creates a bus. Locally topics are auto-created on first use; managed
// Kafka (Aiven) usually disables that, so create them there first.
// sec is the zero value for a local broker, or SecurityFromEnv() for a managed one.
func NewKafka(brokers []string, sec Security) *KafkaBus {
	return &KafkaBus{
		brokers: brokers,
		dialer:  &kafka.Dialer{Timeout: 10 * time.Second, DualStack: true, TLS: sec.TLS, SASLMechanism: sec.SASL},
		writer: &kafka.Writer{
			Addr:      kafka.TCP(brokers...),
			Transport: &kafka.Transport{TLS: sec.TLS, SASL: sec.SASL},
			// Hash partitioner: partition = hash(key) % partitions, so one
			// booking's events always land on the same partition, in order.
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll, // wait until every in-sync replica has it: no loss on a broker crash
			AllowAutoTopicCreation: true,
			BatchTimeout:           10 * time.Millisecond, // don't wait long to fill a batch: we care about latency
		},
	}
}

// Publish writes messages; WriteMessages returns after the broker acknowledges.
func (k *KafkaBus) Publish(ctx context.Context, topic string, msgs ...Message) error {
	out := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		km := kafka.Message{Topic: topic, Key: []byte(m.Key), Value: m.Value}
		for hk, hv := range m.Headers {
			km.Headers = append(km.Headers, kafka.Header{Key: hk, Value: []byte(hv)})
		}
		out = append(out, km)
	}
	return k.writer.WriteMessages(ctx, out...)
}

// Subscribe reads with a consumer group and commits an offset only AFTER the
// handler succeeds: AT-LEAST-ONCE delivery. A crash between "handled" and
// "committed" means a redelivery, which is why consumers must be idempotent.
func (k *KafkaBus) Subscribe(ctx context.Context, topic, group string, h Handler) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     k.brokers,
		Dialer:      k.dialer,
		GroupID:     group,
		Topic:       topic,
		StartOffset: kafka.FirstOffset, // a brand-new group starts from the oldest message
		MaxWait:     500 * time.Millisecond,
	})
	defer r.Close()
	for {
		km, err := r.FetchMessage(ctx) // fetch WITHOUT committing
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			slog.Warn("kafka fetch", "err", err)
			time.Sleep(time.Second)
			continue
		}
		m := Message{Topic: km.Topic, Key: string(km.Key), Value: km.Value, Headers: map[string]string{}}
		for _, hd := range km.Headers {
			m.Headers[hd.Key] = string(hd.Value)
		}
		// The handler owns retries and dead-lettering; by the time it returns,
		// the message is either done or parked in the DLQ, so we commit.
		if err := h(ctx, m); err != nil {
			slog.Error("handler failed; message will be redelivered", "err", err, "offset", km.Offset)
			continue // no commit → redelivered on restart / rebalance
		}
		if err := r.CommitMessages(ctx, km); err != nil && ctx.Err() == nil {
			slog.Warn("kafka commit", "err", err)
		}
	}
}

// Close flushes pending writes.
func (k *KafkaBus) Close() error { return k.writer.Close() }
