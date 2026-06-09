package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"

	"language-intelligence-lakehouse/scraper"
)

const (
	redpandaBroker = "localhost:19092"
	topic          = "tagesschau-articles"
)

func main() {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(redpandaBroker),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatalf("Failed to create Redpanda client: %v", err)
	}
	defer client.Close()

	articles, err := scraper.FetchLatestArticles(func(a scraper.Article) {
		data, err := json.Marshal(a)
		if err != nil {
			log.Printf("Failed to marshal article %q: %v", a.Title, err)
			return
		}

		client.Produce(context.Background(), &kgo.Record{
			Key:   []byte(a.URL),
			Value: data,
		}, func(r *kgo.Record, err error) {
			if err != nil {
				log.Printf("Failed to produce article %q: %v", a.Title, err)
			} else {
				log.Printf("Produced article %q to partition %d offset %d", a.Title, r.Partition, r.Offset)
			}
		})
	})
	if err != nil {
		log.Fatalf("Failed to fetch articles: %v", err)
	}

	// Flush any buffered records before exiting
	if err := client.Flush(context.Background()); err != nil {
		log.Fatalf("Failed to flush producer: %v", err)
	}

	out, _ := json.MarshalIndent(articles, "", "  ")
	fmt.Println(string(out))
}
