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

type City struct {
	Name       string
	Latitude   float64
	Longtitude float64
}

func StartOpenMeteo(ctx context.Context, eventChan chan models.Event) {
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	cities := []City{
		{Name: "Moscow", Latitude: 55.752, Longtitude: 37.6178},
		{Name: "London", Latitude: 51.5085, Longtitude: -0.1257},
		{Name: "New York", Latitude: 40.7143, Longtitude: -74.006},
		{Name: "Budapest", Latitude: 47.4984, Longtitude: 19.0404},
		{Name: "Madrid", Latitude: 40.4165, Longtitude: -3.7026},
		{Name: "Amsterdam", Latitude: 52.374, Longtitude: 4.8897},
		{Name: "Belgrade", Latitude: 44.804, Longtitude: 20.4651},
	}

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			for _, c := range cities {
				go func() {
					link := fmt.Sprintf("%v?latitude=%f&longitude=%f&hourly=temperature_2m&forecast_days=1", config.OpenMeteoAPI, c.Latitude, c.Longtitude)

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
						log.Print(err)
						return
					}

					event := models.Event{
						ID:   c.Name,
						Type: "open_meteo",
						Data: string(data),
						Time: time.Now(),
					}

					select {
					case <-ctx.Done():
						return

					case eventChan <- event:
					}

				}()
			}
		}
	}
}
