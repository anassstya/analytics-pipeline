package main

import (
	"analytics-pipeline/models"
	"analytics-pipeline/sources"
	"analytics-pipeline/storage"
	"context"
	"os"
	"os/signal"
)

func main() {
	eventChan := make(chan models.Event, 10)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rd := storage.NewRedisClient(ctx)
	defer rd.Close()

	go sources.StartHackerNews(ctx, eventChan)
	go sources.StartCoingecko(ctx, eventChan)
	go sources.StartOpenMeteo(ctx, eventChan)
	go sources.StartRandomUser(ctx, eventChan)

	for {
		select {
		case <-ctx.Done():
			return
		case event := <-eventChan:
			if event.Type == "coingecko" || event.Type == "open_meteo" {
				err := rd.Set(ctx, event)
				if err != nil {
					continue
				}
			}
		}
	}
}
