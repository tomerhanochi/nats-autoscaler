package nats

import (
	"encoding/json"
	"fmt"
	"net/http"
	urllib "net/url"

	"github.com/nats-io/nats-server/v2/server"
)

type JszClient interface {
	Consumer(accountName, streamName, consumerName *string) (*server.ConsumerInfo, error)
}

type Client struct {
	Url        string
	HttpClient http.Client
}

func (c *Client) Consumer(accountName, streamName, consumerName *string) (*server.ConsumerInfo, error) {
	jsz, err := c.Jsz()
	if err != nil {
		return nil, fmt.Errorf("failed to fetch jsz: %e", err)
	}
	account, err := extractAccountFromJsz(jsz, accountName)
	if err != nil {
		return nil, fmt.Errorf("failed to extract account from jsz: %e", err)
	}
	consumer, err := extractConsumerFromAccount(account, streamName, consumerName)
	if err != nil {
		return nil, fmt.Errorf("failed to extract consumer from account: %e", err)
	}
	return consumer, nil
}

func extractAccountFromJsz(jsz *server.JSInfo, accountName *string) (*server.AccountDetail, error) {
	for _, account := range jsz.AccountDetails {
		if account.Name != *accountName {
			continue
		}
		return account, nil
	}
	return nil, fmt.Errorf("failed to find account named '%s'", *accountName)
}

func extractConsumerFromAccount(account *server.AccountDetail, streamName *string, consumerName *string) (*server.ConsumerInfo, error) {
	for _, stream := range account.Streams {
		if stream.Name != *streamName {
			continue
		}
		for _, consumer := range stream.Consumer {
			if consumer.Name != *consumerName {
				continue
			}
			return consumer, nil
		}
		return nil, fmt.Errorf("failed to find consumer named '%s' for stream named '%s' in account named '%s'", *consumerName, *streamName, account.Name)
	}
	return nil, fmt.Errorf("failed to find stream named '%s' in account named '%s'", *streamName, account.Name)
}

func (c *Client) Jsz() (*server.JSInfo, error) {
	parsedUrl, err := urllib.Parse(c.Url)
	if err != nil {
		return nil, fmt.Errorf("failed to parse Url '%s': %e", c.Url, err)
	}
	url := jszUrl(*parsedUrl)
	res, err := c.HttpClient.Get(c.Url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch jsz from Url '%s': %e", url, err)
	}
	defer res.Body.Close()
	var jsz server.JSInfo
	if err := json.NewDecoder(res.Body).Decode(&jsz); err != nil {
		return nil, fmt.Errorf("failed to decode json response from '%s': %e", url, err)
	}
	return &jsz, nil
}

func jszUrl(url urllib.URL) string {
	url = *url.JoinPath("jsz")
	q := url.Query()
	q.Set("consumers", "true")
	url.RawQuery = q.Encode()
	return url.String()
}
