package sources

import (
	"analytics-pipeline/config"
	"analytics-pipeline/models"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type NameStr struct {
	Title string `json:"title"`
	First string `json:"first"`
	Last  string `json:"last"`
}

type Person struct {
	Gender string  `json:"gender"`
	Name   NameStr `json:"name"`
}

type Data struct {
	Results []Person `json:"results"`
}

func StartRandomUser(ctx context.Context, eventChan chan models.Event) {
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	ticker := time.NewTicker(50 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			link := fmt.Sprintf("%v?results=%d", config.RandomUserAPI, 5)

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
			if err != nil {
				log.Print(err)
				continue
			}
			resp, err := client.Do(req)
			if err != nil {
				log.Print(err)
				continue
			}

			if resp.StatusCode != 200 {
				log.Print(http.StatusText(resp.StatusCode))
				resp.Body.Close()
				continue
			}

			var res Data

			err = json.NewDecoder(resp.Body).Decode(&res)
			if err != nil {
				log.Print(err)
				resp.Body.Close()
				continue
			}

			resp.Body.Close()

			for _, v := range res.Results {
				id := uuid.NewString()

				event := models.Event{
					ID:   id,
					Type: "rand_user",
					Data: fmt.Sprintf("Name: %s %s %s, gender: %s", v.Name.Title, v.Name.First, v.Name.Last, v.Gender),
					Time: time.Now(),
				}

				select {
				case <-ctx.Done():
					return

				case eventChan <- event:
				}

			}
		}
	}
}
