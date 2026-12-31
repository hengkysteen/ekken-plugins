package main

import (
	"os"

	"github.com/gotd/td/telegram/dcs"
)

func telegramResolver() dcs.Resolver {
	// WebSocket uses Go's HTTP transport, including HTTPS_PROXY and NO_PROXY.
	if os.Getenv("HTTPS_PROXY") != "" || os.Getenv("https_proxy") != "" {
		return dcs.Websocket(dcs.WebsocketOptions{})
	}
	return dcs.DefaultResolver()
}
