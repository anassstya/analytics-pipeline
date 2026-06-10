package sources

import (
	"analytics-pipeline/config"
	"analytics-pipeline/models"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

func StartCoingecko(ctx context.Context, eventChan chan models.Event) {
	coins := []string{"bitcoin", "ethereum", "solana", "tether", "tron", "dogecoin"}

	ticker := time.NewTicker(3 * time.Minute)
	defer ticker.Stop()

	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, c := range coins {
				go func() {
					link := fmt.Sprintf("%v?ids=%s&vs_currencies=usd", config.CoingeckoAPI, c)

					req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
					if err != nil {
						log.Print(err)
						return
					}
					resp, err := client.Do(req)
					if err != nil {
						log.Print(err)
						return
					}
					defer resp.Body.Close()

					if resp.StatusCode != 200 {
						log.Print(http.StatusText(resp.StatusCode))
						return
					}

					data, err := io.ReadAll(resp.Body)
					if err != nil {
						log.Printf("couldn't read body: %v", err)
						return
					}

					ev := models.Event{
						ID:   c,
						Type: "coingecko",
						Data: string(data),
						Time: time.Now(),
					}

					select {
					case <-ctx.Done():
						return

					case eventChan <- ev:
					}

				}()
			}
		}
	}

}
