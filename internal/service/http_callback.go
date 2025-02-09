package service

import (
	"bytes"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/bytedance/sonic"
)

type HTTPCallback struct {
	client *http.Client
}

func NewHTTPCallback() *HTTPCallback {
	return &HTTPCallback{
		client: &http.Client{
			Timeout: time.Second * 10,
		},
	}
}

func (h *HTTPCallback) Send(url string, data interface{}) error {
	jsonData, err := sonic.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal data: %w", err)
	}

	resp, err := h.client.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return fmt.Errorf("send http callback: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("callback returned non-200 status: %d", resp.StatusCode)
	}

	log.Printf("✅ HTTP callback sent to %s", url)
	return nil
}
