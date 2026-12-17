//go:build relaybench

package intake

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
)

type benchMessage struct {
	body []byte
	key  string
}

const (
	benchCount    = 200000
	benchWarm     = 4096
	benchStations = 1000
)

// The station histogram is exactly flat. The seed only selects their order.
// Each path contains a fixed-width unique sequence, independent of station.
func benchInput(count int) []benchMessage {
	keys := make([]int, count)
	for i := range keys {
		keys[i] = i % benchStations
	}
	rand.New(rand.NewPCG(20261217, 7)).Shuffle(count, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	rows := make([]benchMessage, count)
	for i, n := range keys {
		key := fmt.Sprintf("S%03d", n)
		body := fmt.Appendf(nil, "20261217014955.382 https://dd1.weather.gc.ca/ 20261217/WXO-DD/observations/swob-ml/20261217/%s/2026-12-17-0149-%s-AUTO-minute-swob-%06d.xml", key, key, i)
		rows[i] = benchMessage{body: body, key: key}
	}
	return rows
}

func benchDial(ctx context.Context, network, address string) (net.Conn, error) {
	switch address {
	case "127.0.0.1:19092", "127.0.0.1:19093", "127.0.0.1:19094":
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	return nil, errors.New("non-lab Kafka address rejected")
}
