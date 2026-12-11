// Package config loads the application settings from the environment.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	ServerAddr  string
	RedisAddr   string
	PostgresURL *url.URL
}

func Load() (Config, error) {
	if err := godotenv.Load(".env"); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return Config{}, fmt.Errorf("load .env: %w", err)
		}
		log.Println("No .env file, using environment variables only")
	}

	var missing []string
	require := func(key string) string {
		value := os.Getenv(key)
		if value == "" {
			missing = append(missing, key)
		}
		return value
	}

	host := require("SERVER_DOMAIN")
	serverPort := require("SERVER_PORT")
	redisPort := require("REDIS_PORT")
	pgPort := require("POSTGRES_PORT")
	pgUser := require("POSTGRES_USER")
	pgPassword := require("POSTGRES_PASSWORD")
	pgDB := require("POSTGRES_DB")

	if len(missing) > 0 {
		return Config{}, fmt.Errorf("missing environment variables: %s", strings.Join(missing, ", "))
	}

	return Config{
		ServerAddr: ":" + serverPort,
		RedisAddr:  net.JoinHostPort(host, redisPort),
		PostgresURL: &url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(pgUser, pgPassword),
			Host:     net.JoinHostPort(host, pgPort),
			Path:     pgDB,
			RawQuery: "sslmode=disable",
		},
	}, nil
}
