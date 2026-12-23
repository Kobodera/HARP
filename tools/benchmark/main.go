// benchmark tests decode throughput under different load patterns
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

type Timings struct {
	PredictedPerSecond float64 `json:"predicted_per_second"`
	PromptPerSecond    float64 `json:"prompt_per_second"`
	PredictedN         int     `json:"predicted_n"`
	PromptN            int     `json:"prompt_n"`
}

type Usage struct {
	CompletionTokens int `json:"completion_tokens"`
	PromptTokens     int `json:"prompt_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type Response struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage   Usage   `json:"usage"`
	Timings Timings `json:"timings"`
}

type Result struct {
	Name              string
	Tokens            int
	Seconds           float64
	TPS               float64
	PredictedPerSec   float64
	Error             string
}

func main() {
	url := flag.String("url", "http://192.168.50.183:8080/v1/chat/completions", "backend URL")
	model := flag.String("model", "qwen3-30b-a3b", "model name")
	concurrent := flag.Int("concurrent", 1, "number of concurrent requests")
	tokens := flag.Int("tokens", 200, "max tokens per request")
	stream := flag.Bool("stream", false, "use streaming")
	rounds := flag.Int("rounds", 3, "number of test rounds")
	flag.Parse()

	fmt.Printf("Benchmark: %s (model=%s, concurrent=%d, tokens=%d, stream=%v)\n\n",
		*url, *model, *concurrent, *tokens, *stream)

	for round := 1; round <= *rounds; round++ {
		fmt.Printf("Round %d/%d:\n", round, *rounds)
		
		var results []Result
		var mu sync.Mutex
		var wg sync.WaitGroup

		start := time.Now()
		for i := 0; i < *concurrent; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				result := testRequest(*url, *model, *tokens, *stream, fmt.Sprintf("req-%d", idx))
				mu.Lock()
				results = append(results, result)
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(start)

		for _, r := range results {
			if r.Error != "" {
				fmt.Printf("  %s: ERROR %s\n", r.Name, r.Error)
			} else {
				fmt.Printf("  %s: tokens=%d secs=%.1f tps=%.1f predicted_per_second=%.1f\n",
					r.Name, r.Tokens, r.Seconds, r.TPS, r.PredictedPerSec)
			}
		}
		
		// Calculate aggregate stats
		var totalTokens, sumTPS, sumPredicted float64
		count := 0
		for _, r := range results {
			if r.Error == "" {
				totalTokens += float64(r.Tokens)
				sumTPS += r.TPS
				sumPredicted += r.PredictedPerSec
				count++
			}
		}
		if count > 0 {
			aggTPS := totalTokens / elapsed.Seconds()
			avgTPS := sumTPS / float64(count)
			avgPredicted := sumPredicted / float64(count)
			fmt.Printf("  AGGREGATE: total_tokens=%d wall_time=%.1fs agg_tps=%.1f avg_tps=%.1f avg_predicted=%.1f\n\n",
				int(totalTokens), elapsed.Seconds(), aggTPS, avgTPS, avgPredicted)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func testRequest(url, model string, maxTokens int, stream bool, name string) Result {
	body := map[string]interface{}{
		"model":      model,
		"max_tokens": maxTokens,
		"stream":     stream,
		"messages": []map[string]string{
			{"role": "user", "content": "Count from 1 to 100 slowly, thinking about each number."},
		},
	}
	bodyBytes, _ := json.Marshal(body)

	req, err := http.NewRequest("POST", url, bytes.NewReader(bodyBytes))
	if err != nil {
		return Result{Name: name, Error: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return Result{Name: name, Error: err.Error()}
	}
	defer resp.Body.Close()

	if stream {
		return parseStreamResponse(resp, name, start)
	}
	return parseJSONResponse(resp, name, start)
}

func parseJSONResponse(resp *http.Response, name string, start time.Time) Result {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return Result{Name: name, Error: fmt.Sprintf("read: %v", err)}
	}

	var r Response
	if err := json.Unmarshal(body, &r); err != nil {
		return Result{Name: name, Error: fmt.Sprintf("unmarshal: %v", err)}
	}

	elapsed := time.Since(start).Seconds()
	tokens := r.Usage.CompletionTokens
	tps := float64(tokens) / elapsed

	return Result{
		Name:            name,
		Tokens:          tokens,
		Seconds:         elapsed,
		TPS:             tps,
		PredictedPerSec: r.Timings.PredictedPerSecond,
	}
}

func parseStreamResponse(resp *http.Response, name string, start time.Time) Result {
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	var tokens int
	var predictedPerSec float64

	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.HasPrefix(line, []byte("data: ")) {
			continue
		}
		payload := line[6:]
		if bytes.Equal(payload, []byte("[DONE]")) {
			break
		}

		var r Response
		if err := json.Unmarshal(payload, &r); err != nil {
			continue
		}

		if r.Usage.CompletionTokens > 0 {
			tokens = r.Usage.CompletionTokens
		}
		if r.Timings.PredictedPerSecond > 0 {
			predictedPerSec = r.Timings.PredictedPerSecond
		}
	}

	elapsed := time.Since(start).Seconds()
	tps := float64(tokens) / elapsed

	return Result{
		Name:            name,
		Tokens:          tokens,
		Seconds:         elapsed,
		TPS:             tps,
		PredictedPerSec: predictedPerSec,
	}
}