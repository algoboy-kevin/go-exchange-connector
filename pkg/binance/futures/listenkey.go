package futures

import (
	"context"
	"encoding/json"
	"net/http"
)

const (
	listenKeyRoute        = "/listenKey"
	unsignedListenKeyPath = "/fapi/v1/listenKey"
)

// The listenKey endpoints are authenticated with the X-MBX-APIKEY header only:
// they carry NO timestamp and NO signature. An Aster-style venue instead
// requires the API-wallet signature on the same lifecycle — SignListenKey
// routes all three calls through the Signer under APIPrefix.

// NewListenKey creates a user-data stream listen key (POST the listenKey
// route: unsigned /fapi/v1/listenKey by default, signed under APIPrefix when
// SignListenKey is set).
func (c *Client) NewListenKey(ctx context.Context) (string, error) {
	path, signed := c.listenKeyRequest()
	body, err := c.do(ctx, http.MethodPost, path, nil, signed)
	if err != nil {
		return "", err
	}
	return decodeListenKey(body)
}

// KeepAliveListenKey extends the listen key's lifetime by 60 minutes (PUT the
// listenKey route). The key is the one most recently created for this API key;
// Binance returns an empty body on success.
func (c *Client) KeepAliveListenKey(ctx context.Context) error {
	path, signed := c.listenKeyRequest()
	_, err := c.do(ctx, http.MethodPut, path, nil, signed)
	return err
}

// CloseListenKey invalidates the listen key (DELETE the listenKey route).
func (c *Client) CloseListenKey(ctx context.Context) error {
	path, signed := c.listenKeyRequest()
	_, err := c.do(ctx, http.MethodDelete, path, nil, signed)
	return err
}

// listenKeyRequest reports where the lifecycle calls go and whether they are
// signed: an API-wallet client signs them under APIPrefix, everything else
// keeps the unsigned /fapi/v1 path.
func (c *Client) listenKeyRequest() (path string, signed bool) {
	if c.signer != nil && c.signListenKey {
		return c.signedPath(listenKeyRoute), true
	}
	return unsignedListenKeyPath, false
}

func decodeListenKey(body []byte) (string, error) {
	var out struct {
		ListenKey string `json:"listenKey"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", &transportError{err: err}
	}
	return out.ListenKey, nil
}
