// Package jsonrpc holds minimal JSON-RPC 1.0/2.0 types used by the proxy.
// Bodies are forwarded byte-for-byte; parsing is only for routing and
// classification.
package jsonrpc

import (
	"bytes"
	"encoding/json"
	"errors"
)

// Standard and proxy error codes.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeInternal       = -32603
	CodeNoUpstream     = -32050 // proxy: no healthy upstream could serve the call
	CodeRateLimited    = -32005
)

// Request is a parsed request (or batch item).
type Request struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// IsNotification reports whether the request carries no id.
func (r *Request) IsNotification() bool { return len(r.ID) == 0 }

// Error is a JSON-RPC error object.
type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Response is a parsed response. HasResult distinguishes "result": null from
// a missing result.
type Response struct {
	ID        json.RawMessage
	Result    json.RawMessage
	HasResult bool
	Error     *Error
}

// Item is one call plus its original bytes.
type Item struct {
	Req Request
	Raw json.RawMessage
}

// ErrEmptyBatch is returned for "[]".
var ErrEmptyBatch = errors.New("empty batch")

// ParseBody splits a request body into items.
func ParseBody(body []byte) (items []Item, batch bool, err error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, false, errors.New("empty body")
	}
	if body[0] == '[' {
		var raws []json.RawMessage
		if err := json.Unmarshal(body, &raws); err != nil {
			return nil, true, err
		}
		if len(raws) == 0 {
			return nil, true, ErrEmptyBatch
		}
		items = make([]Item, len(raws))
		for i, r := range raws {
			items[i].Raw = r
			// An invalid item keeps Method == "" and is answered with an error.
			_ = json.Unmarshal(r, &items[i].Req)
		}
		return items, true, nil
	}
	var it Item
	if err := json.Unmarshal(body, &it.Req); err != nil {
		return nil, false, err
	}
	it.Raw = body
	return []Item{it}, false, nil
}

// ParseResponse parses one response object. ok is false when the bytes are
// not a JSON-RPC response.
func ParseResponse(b []byte) (*Response, bool) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, false
	}
	res, hasR := m["result"]
	e, hasE := m["error"]
	if !hasR && !hasE {
		return nil, false
	}
	r := &Response{ID: m["id"], Result: res, HasResult: hasR}
	if hasE && !bytes.Equal(bytes.TrimSpace(e), []byte("null")) {
		var er Error
		if err := json.Unmarshal(e, &er); err != nil {
			// Some providers send "error": "string".
			var s string
			_ = json.Unmarshal(e, &s)
			if s == "" {
				s = string(e)
			}
			er = Error{Code: CodeInternal, Message: s}
		}
		r.Error = &er
	}
	return r, true
}

// ParseBatchResponse parses an array response into raw items.
func ParseBatchResponse(b []byte) ([]json.RawMessage, bool) {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || b[0] != '[' {
		return nil, false
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(b, &raws); err != nil {
		return nil, false
	}
	return raws, true
}

// ErrorResponse builds an error response for id.
func ErrorResponse(id json.RawMessage, code int, msg string) []byte {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	out, _ := json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   Error           `json:"error"`
	}{"2.0", id, Error{Code: code, Message: msg}})
	return out
}

// NewRequest marshals a request with id 1.
func NewRequest(method string, params json.RawMessage) []byte {
	if len(params) == 0 {
		params = json.RawMessage("[]")
	}
	b, _ := json.Marshal(Request{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: method, Params: params})
	return b
}

// IDKey returns a canonical map key for an id.
func IDKey(id json.RawMessage) string {
	var v any
	if json.Unmarshal(id, &v) != nil {
		return string(id)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// WithID returns resp with its "id" replaced by id (unchanged if equal).
func WithID(resp []byte, id json.RawMessage) []byte {
	var m map[string]json.RawMessage
	if json.Unmarshal(resp, &m) != nil {
		return resp
	}
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	if bytes.Equal(bytes.TrimSpace(m["id"]), bytes.TrimSpace(id)) {
		return resp
	}
	m["id"] = id
	out, err := json.Marshal(m)
	if err != nil {
		return resp
	}
	return out
}

// ResultResponse builds a success response in the request's dialect:
// JSON-RPC 2.0, or Bitcoin Core's 1.0 shape with "error": null.
func ResultResponse(req Request, result json.RawMessage) []byte {
	id := req.ID
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	if req.JSONRPC == "2.0" {
		out, _ := json.Marshal(struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  json.RawMessage `json:"result"`
		}{"2.0", id, result})
		return out
	}
	out, _ := json.Marshal(struct {
		Result json.RawMessage `json:"result"`
		Error  *Error          `json:"error"`
		ID     json.RawMessage `json:"id"`
	}{result, nil, id})
	return out
}
