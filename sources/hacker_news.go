package sources

import (
	"analytics-pipeline/config"
	"analytics-pipeline/models"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

func StartHackerNews(ctx context.Context, eventChan chan models.Event) {
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	readID := make(map[int]bool)

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, config.HackerNewsAPI, nil)
			if err != nil {
				log.Println(err)
				continue
			}
			resp, err := client.Do(req)
			if err != nil {
				log.Println(err)
				continue
			}

			if resp.StatusCode != 200 {
				log.Print(http.StatusText(resp.StatusCode))
				resp.Body.Close()
				continue
			}

			arr := make([]int, 0)

			err = json.NewDecoder(resp.Body).Decode(&arr)
			if err != nil {
				log.Println(err)
				resp.Body.Close()
				continue
			}

			resp.Body.Close()

			for _, v := range arr {
				if _, ok := readID[v]; ok {
					continue
				}

				readID[v] = true
				go func() {
					link := fmt.Sprintf("%v%d.json", config.HackerNewsSingleAPI, v)

					req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
					if err != nil {
						log.Print(err)
						return
					}
					resp, err := client.Do(req)
					if err != nil {
						log.Println(err)
						return
					}
					defer resp.Body.Close()

					if resp.StatusCode != 200 {
						log.Print(http.StatusText(resp.StatusCode))
						return
					}

					b, err := io.ReadAll(resp.Body)
					if err != nil {
						log.Println(err)
						return
					}

					ev := models.Event{
						ID:   fmt.Sprintf("%d", v),
						Type: "news_hacker",
						Data: string(b),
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
