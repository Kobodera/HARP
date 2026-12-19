// Command firstline opens N concurrent streaming requests against the
// proxy and prints the first SSE line of each response. With more requests
// than free slots, queued responses start with a ": harp queued"
// keep-alive comment — this tool makes that observable live.
package main

import (
	"bufio"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

func main() {
	n := 7
	url := "http://127.0.0.1:8787/v1/chat/completions"
	body := `{"model":"node-3-bulk","stream":true,"messages":[{"role":"user","content":"Count slowly from one to thirty, one number per line."}],"max_tokens":128}`

	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
			if err != nil {
				mu.Lock()
				results[i] = fmt.Sprintf("req %d: build error %v", i, err)
				mu.Unlock()
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				mu.Lock()
				results[i] = fmt.Sprintf("req %d: ERROR %v", i, err)
				mu.Unlock()
				return
			}
			defer resp.Body.Close()
			sc := bufio.NewScanner(resp.Body)
			first := ""
			if sc.Scan() {
				first = sc.Text()
			}
			if len(first) > 70 {
				first = first[:70]
			}
			mu.Lock()
			results[i] = fmt.Sprintf("req %d: backend=%-5s first=%q", i, resp.Header.Get("X-Harp-Backend"), first)
			mu.Unlock()
			// Closing here cancels the upstream stream and frees the slot,
			// letting queued requests drain quickly.
		}(i)
	}
	start := time.Now()
	wg.Wait()
	for _, r := range results {
		fmt.Println(r)
	}
	fmt.Printf("done in %v\n", time.Since(start).Round(time.Millisecond))
}
