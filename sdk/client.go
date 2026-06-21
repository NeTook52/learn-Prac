package sdk

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

type Client struct {
	BrokerURL string
}

func NewClient(url string) *Client {
	return &Client{BrokerURL: url}
}

func (c *Client) Publish(topic, msg string) error {
	resp, err := http.Post(fmt.Sprintf("%s/publish?topic=%s&msg=%s", c.BrokerURL, topic, url.QueryEscape(msg)), "text/plain", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}

func (c *Client) Consume(topic, group string) (int, string, error) {
	resp, err := http.Get(fmt.Sprintf("%s/consume?topic=%s&group=%s", c.BrokerURL, topic, group))
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, "", fmt.Errorf("нет новых сообщений")
	}

	body, _ := io.ReadAll(resp.Body)
	idStr := resp.Header.Get("X-Message-ID")
	id, _ := strconv.Atoi(idStr)

	return id, string(body), nil
}

func (c *Client) Ack(topic, group string, id int) error {
	resp, err := http.Post(fmt.Sprintf("%s/ack?topic=%s&group=%s&id=%d", c.BrokerURL, topic, group, id), "text/plain", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}

// Вызывается при рестарте подписчика для чтения с последнего offset
func (c *Client) ResetOffset(topic, group string) error {
	resp, err := http.Get(fmt.Sprintf("%s/reset?topic=%s&group=%s", c.BrokerURL, topic, group))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}