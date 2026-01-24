package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type FindRequest struct {
	Filter     any            `json:"filter,omitempty"`
	Projection map[string]any `json:"projection,omitempty"`
	Sort       map[string]any `json:"sort,omitempty"`
	Limit      int64          `json:"limit,omitempty"`
	Skip       int64          `json:"skip,omitempty"`
}

type FindOneRequest struct {
	Filter     any            `json:"filter,omitempty"`
	Projection map[string]any `json:"projection,omitempty"`
}

type UpdateRequest struct {
	Filter any            `json:"filter,omitempty"`
	Patch  map[string]any `json:"data,omitempty"`
	Upsert bool           `json:"upsert,omitempty"`
}

type DeleteRequest struct {
	Filter any `json:"filter,omitempty"`
}

type Request interface {
	FindRequest | FindOneRequest | UpdateRequest | DeleteRequest
}

func decodeRequest[T Request](r *http.Request) (*T, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fmt.Errorf("read request body error: %w", err)
	}
	var data T
	if len(body) > 0 {
		if err = json.Unmarshal(body, &data); err != nil {
			return nil, fmt.Errorf("unmarshal request body error: %w", err)
		}
	}
	return &data, nil
}
