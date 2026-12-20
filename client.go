package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"time"
)

const (
	downSize = 32_000_000
	upSize   = 8_000_000
	chunk    = 8_000_000
	capBytes = 400_000_000
)

type probe struct {
	client *http.Client
	host   string
	key    string
	mode   string
	data   []byte
}

func (p *probe) transfer(ctx context.Context, op string, size int) (int, error) {
	method, status := http.MethodGet, http.StatusOK
	var body io.Reader
	if op == "up" {
		method, status = http.MethodPost, http.StatusNoContent
		body = bytes.NewReader(p.data[:size])
	} else if p.mode == "sustained" {
		// Empty non-replayable body: stale keep-alive par GET retry nahi hoga.
		body = io.NopCloser(bytes.NewReader(nil))
	}
	url := fmt.Sprintf("https://%s/%s?n=%d", p.host, op, size)
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return 0, errors.New("invalid request")
	}
	req.Header.Set("X-Bench-Key", p.key)
	req.Header.Set("Accept-Encoding", "identity")
	if op == "up" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return 0, context.DeadlineExceeded
		}
		return 0, errors.New(op + " request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		return 0, fmt.Errorf("%s HTTP %d", op, resp.StatusCode)
	}
	if op == "up" {
		return size, nil
	}
	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, int64(size)+1))
	if errors.Is(err, context.DeadlineExceeded) {
		return int(n), context.DeadlineExceeded
	}
	if err != nil || int(n) != size {
		return int(n), fmt.Errorf("download incomplete or invalid: read %d, expected %d", n, size)
	}
	return size, nil
}

func (p *probe) sustained() (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	total := 0
	for total < capBytes {
		n, err := p.transfer(ctx, "down", chunk)
		total += n
		if err == context.DeadlineExceeded && ctx.Err() != nil && total > 0 {
			break
		}
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (p *probe) batch(op string, streams int) (int, int, error) {
	if p.mode == "sustained" {
		n, err := p.sustained()
		return n, 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	type result struct {
		direction string
		bytes     int
		err       error
	}
	results := make(chan result, 2*streams)
	jobs := 0
	for i := 0; i < streams; i++ {
		for direction, size := range map[string]int{"down": downSize, "up": upSize} {
			if op != "duplex" && op != direction {
				continue
			}
			jobs++
			go func(dir string, n int) {
				count, err := p.transfer(ctx, dir, n)
				results <- result{dir, count, err}
			}(direction, size/streams)
		}
	}
	var down, up int
	var failure error
	for ; jobs > 0; jobs-- {
		r := <-results
		if r.direction == "down" {
			down += r.bytes
		} else {
			up += r.bytes
		}
		if r.err != nil && failure == nil {
			failure = r.err
			cancel()
		}
	}
	return down, up, failure
}

func run() int {
	if len(os.Args) != 2 {
		return 2
	}
	p := probe{host: os.Getenv("BENCH_HOST"), key: os.Getenv("BENCH_KEY"), mode: os.Args[1]}
	valid := regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.onrender\.com$`)
	if !valid.MatchString(p.host) || p.key == "" {
		fmt.Fprintln(os.Stderr, "invalid BENCH_HOST or missing BENCH_KEY")
		return 2
	}
	streams := map[string]int{"1": 1, "4": 4, "8": 8, "16": 16, "32": 32, "duplex": 4, "sustained": 1}[p.mode]
	if streams == 0 {
		return 2
	}
	rounds, ops := 3, []string{"down", "up"}
	switch p.mode {
	case "duplex":
		ops = []string{"duplex"}
	case "sustained":
		rounds, ops = 1, []string{"down"}
	}
	if p.mode != "sustained" {
		p.data = make([]byte, upSize/streams)
	}
	p.client = &http.Client{
		Transport: &http.Transport{
			TLSNextProto:        map[string]func(string, *tls.Conn) http.RoundTripper{},
			DisableCompression:  true,
			DisableKeepAlives:   p.mode != "sustained",
			TLSHandshakeTimeout: 10 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer p.client.CloseIdleConnections()
	out := json.NewEncoder(os.Stdout)
	for round := 1; round <= rounds; round++ {
		for _, op := range ops {
			start := time.Now()
			down, up, err := p.batch(op, streams)
			seconds := time.Since(start).Seconds()
			row := map[string]any{
				"mode": p.mode, "lang": "go", "round": round, "op": op, "seconds": seconds,
				"down_bytes": down, "up_bytes": up,
				"down_mbps": float64(down) * 8 / seconds / 1e6,
				"up_mbps":   float64(up) * 8 / seconds / 1e6,
			}
			if err != nil {
				row["error"] = err.Error()
			}
			if out.Encode(row) != nil || err != nil {
				return 1
			}
		}
	}
	return 0
}

func main() { os.Exit(run()) }
