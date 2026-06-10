package storage

import (
	"analytics-pipeline/models"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	rdb *redis.Client
}

func NewRedisClient(ctx context.Context) *RedisClient {
	rdb := redis.NewClient(&redis.Options{
		Addr: "redis:6379",

		DialerRetries:      3,
		DialerRetryTimeout: 100 * time.Millisecond,

		Password: "",
		DB:       0,
	})

	return &RedisClient{rdb: rdb}
}

func (r *RedisClient) Set(ctx context.Context, event models.Event) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		var key string

		switch event.Type {
		case "coingecko":
			key = fmt.Sprintf("coingecko:%s", event.ID)
		case "open_meteo":
			key = fmt.Sprintf("open_meteo:%s", event.ID)
		case "":
			return nil
		}

		data, err := json.Marshal(event)
		if err != nil {
			log.Println(err)
			return err
		}

		err = r.rdb.Set(ctx, key, data, 24*time.Hour).Err()
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *RedisClient) Close() error {
	return r.rdb.Close()
}
