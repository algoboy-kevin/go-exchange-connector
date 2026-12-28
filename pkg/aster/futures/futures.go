// Package futures is the Aster perpetuals (fapi.asterdex.com) signed REST client
// and user-data stream.
//
// Aster serves the legacy Binance USDⓈ-M futures layout, so this package does
// not fork pkg/binance/futures: it configures that client for the Aster hosts
// and routes and re-exports its types. The differences, all from the Aster API
// doc recorded in exchange-docs-hub (catalog `aster`, markdown source
// docs.asterdex.com/for-developers/aster-api/api-documentation.md):
//
//   - hosts: REST https://fapi.asterdex.com, WS wss://fstream.asterdex.com;
//   - signing: every signed route lives under /fapi/v3 and carries a
//     microsecond nonce, the API-wallet address and an EIP-712 signature
//     instead of a timestamp and an HMAC (signer.go); the public market-data
//     routes keep their /fapi/v1 paths and stay unsigned;
//   - positions: GET /fapi/v3/positionRisk;
//   - account reads: GET /fapi/v3/balance, GET /fapi/v3/accountWithJoinMargin
//     (the join-margin account: the USDT wallet alone under-reports a wallet
//     holding collateral in another asset) and GET /fapi/v3/leverageBrackets;
//   - income history: GET /fapi/v3/income with the Binance /fapi/v1/income
//     parameters and row fields; /fapi/v3/incomePage is the cursor variant and
//     is not used, so the read pages by time window on both venues;
//   - klines: GET /fapi/v1/klines is the shared public read unchanged (12-column
//     array, Binance weight bands); live on Aster the interval set is 1m..1M and
//     1s is rejected with -1120, so the typed Interval list carries no 1s;
//   - funding-rate history: GET /fapi/v1/fundingRate is the shared public read
//     unchanged (rows of symbol, fundingTime ms, fundingRate as a decimal JSON
//     string; limit max 1000). Live on Aster limit=1001 answers HTTP 200 with a
//     {"status":"ERROR","code":"000002","errorData":{...}} envelope, which the
//     shared decode surfaces as a typed venue error, and an unknown symbol
//     answers []. The endpoint sends no X-MBX-USED-WEIGHT-1M header, so the
//     shared client charges the documented weight constant;
//   - user stream: wss://fstream.asterdex.com/ws/<listenKey>, no events filter,
//     and the listen key lifecycle is signed like any other v3 route;
//   - no testnet is documented, so there is no Network option;
//   - order/batch/cancel routes, batch caps (place 5, cancel 10),
//     countdownCancelAll (0 stops the timer) and the ORDER_TRADE_UPDATE /
//     ACCOUNT_UPDATE payloads match Binance.
//
// Limits from the doc: a WS connection lives 24 h, the server pings every 5 min
// (no pong in 15 min closes it), at most 10 inbound msg/s and 200 streams per
// connection, 429 means back off and repeated 429s lead to a 418 IP ban.
// Spot (sapi.asterdex.com, v3 wallet signing) is not implemented here.
package futures

import (
	"net/http"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/binance"
	bn "github.com/algoboy-kevin/go-exchange-connector/pkg/binance/futures"
)

const (
	// BaseURL is the production REST host.
	BaseURL = "https://fapi.asterdex.com"
	// WSBaseURL is the production WebSocket host.
	WSBaseURL = "wss://fstream.asterdex.com"
	// PositionRiskPath is the v3 positions route.
	PositionRiskPath = "/fapi/v3/positionRisk"
	// BalancePath is the v3 account-balance route (weight 5).
	BalancePath = "/fapi/v3/balance"
	// AccountPath is the v3 join-margin account route. The non-join-margin
	// /fapi/v3/account reports the USDT wallet alone, so an account holding
	// collateral in USD1 reads 0 there.
	AccountPath = "/fapi/v3/accountWithJoinMargin"
	// LeverageBracketsPath is the v3 leverage-bracket route (weight 1). The
	// singular /fapi/v3/leverageBracket is deprecated and answers the same.
	LeverageBracketsPath = "/fapi/v3/leverageBrackets"

	apiPrefix   = "/fapi/v3"
	httpTimeout = 30 * time.Second
)

// Types are shared with the Binance futures client; the payloads are identical.
type (
	Client                    = bn.Client
	OrderReq                  = bn.OrderReq
	Order                     = bn.Order
	BatchItem                 = bn.BatchItem
	ExchangeInfo              = bn.ExchangeInfo
	PositionRisk              = bn.PositionRisk
	Account                   = bn.Account
	AccountAsset              = bn.AccountAsset
	Balance                   = bn.Balance
	Income                    = bn.Income
	IncomeReq                 = bn.IncomeReq
	Interval                  = bn.Interval
	KlinesRequest             = bn.KlinesRequest
	Kline                     = bn.Kline
	FundingRateHistoryRequest = bn.FundingRateHistoryRequest
	FundingRate               = bn.FundingRate
	Bracket                   = bn.Bracket
	BracketTier               = bn.BracketTier
	APIError                  = bn.APIError
	ConfigError               = bn.ConfigError
	ValidationError           = bn.ValidationError
	UserStream                = bn.UserStream
	UserStreamStats           = bn.UserStreamStats
	OrderTradeUpdate          = bn.OrderTradeUpdate
	OrderUpdate               = bn.OrderUpdate
	AccountUpdate             = bn.AccountUpdate
	AccountUpdateData         = bn.AccountUpdateData
)

// Kline intervals and the venue limit, re-exported from the shared client.
const (
	Interval1m     = bn.Interval1m
	Interval3m     = bn.Interval3m
	Interval5m     = bn.Interval5m
	Interval15m    = bn.Interval15m
	Interval30m    = bn.Interval30m
	Interval1h     = bn.Interval1h
	Interval2h     = bn.Interval2h
	Interval4h     = bn.Interval4h
	Interval6h     = bn.Interval6h
	Interval8h     = bn.Interval8h
	Interval12h    = bn.Interval12h
	Interval1d     = bn.Interval1d
	Interval3d     = bn.Interval3d
	Interval1w     = bn.Interval1w
	Interval1M     = bn.Interval1M
	KlinesMaxLimit = bn.KlinesMaxLimit

	FundingRateHistoryMaxLimit     = bn.FundingRateHistoryMaxLimit
	FundingRateHistoryDefaultLimit = bn.FundingRateHistoryDefaultLimit
	FundingRateHistoryWeight       = bn.FundingRateHistoryWeight
)

// Error classifiers and sentinels, re-exported from the shared client.
var (
	IsUncertain      = bn.IsUncertain
	IsRateLimited    = bn.IsRateLimited
	IsValidation     = bn.IsValidation
	IsUnknownOrder   = bn.IsUnknownOrder
	ErrTooManyOrders = bn.ErrTooManyOrders
	KlinesWeight     = bn.KlinesWeight

	NextFundingRateStartMs = bn.NextFundingRateStartMs
)

// Config configures a Client. BaseURL defaults to the production host; tests
// point it at an httptest server. An API wallet needs APIWalletAddress and
// APIWalletPrivateKey together and signs every signed route; without them the
// shared client keeps its HMAC path, which Aster's v3 routes do not accept.
// RecvWindow defaults to 5 s.
type Config struct {
	BaseURL             string
	APIKey              string
	APISecret           string
	APIWalletAddress    string
	APIWalletPrivateKey string
	RecvWindow          time.Duration
	HTTP                *http.Client
}

// New builds an Aster futures client.
func New(cfg Config) (*Client, error) {
	base := cfg.BaseURL
	if base == "" {
		base = BaseURL
	}
	signer, err := cfg.walletSigner()
	if err != nil {
		return nil, err
	}
	return bn.New(bn.Config{
		BaseURL:              base,
		APIKey:               cfg.APIKey,
		APISecret:            cfg.APISecret,
		RecvWindow:           cfg.RecvWindow,
		HTTP:                 cfg.HTTP,
		Signer:               signer,
		APIPrefix:            apiPrefix,
		HTTPTimeout:          httpTimeout,
		SignListenKey:        true,
		PositionRiskPath:     PositionRiskPath,
		AccountPath:          AccountPath,
		BalancePath:          BalancePath,
		LeverageBracketsPath: LeverageBracketsPath,
	})
}

func (c Config) walletSigner() (Signer, error) {
	switch {
	case c.APIWalletAddress == "" && c.APIWalletPrivateKey == "":
		return nil, nil
	case c.APIWalletAddress == "" || c.APIWalletPrivateKey == "":
		return nil, &ConfigError{Reason: "an API wallet needs both APIWalletAddress and APIWalletPrivateKey"}
	}
	return NewWalletSigner(c.APIWalletAddress, c.APIWalletPrivateKey)
}

// UserStreamConfig configures a user-data stream. WSURL defaults to the
// production host; KeepAliveInterval defaults to 30 min (a listenKey lives 60).
type UserStreamConfig struct {
	Client              *Client
	WSURL               string
	KeepAliveInterval   time.Duration
	ReconnectIntervalMs int64
}

// NewUserStream builds a user-data stream dialing <WSURL>/ws/<listenKey>.
func NewUserStream(cfg UserStreamConfig) (*UserStream, error) {
	ws := cfg.WSURL
	if ws == "" {
		ws = WSBaseURL
	}
	return bn.NewUserStream(bn.UserStreamConfig{
		Client:              cfg.Client,
		WSURL:               ws,
		KeyInPath:           true,
		KeepAliveInterval:   cfg.KeepAliveInterval,
		ReconnectIntervalMs: cfg.ReconnectIntervalMs,
	})
}

// MarketOptions points the Binance market-data manager (binance.NewWithOptions)
// at Aster's perpetuals streams: one raw endpoint, wss://fstream.asterdex.com/ws,
// carries aggTrade, kline, markPrice, bookTicker and depth; REST depth
// snapshots come from fapi.asterdex.com. Use binance.MarketPerp. Stream names
// must be lowercase and a connection holds at most 200 streams.
func MarketOptions() binance.Options {
	return binance.Options{
		PerpMarketWS: WSBaseURL + "/ws",
		PerpPublicWS: WSBaseURL + "/ws",
		PerpREST:     BaseURL,
	}
}
