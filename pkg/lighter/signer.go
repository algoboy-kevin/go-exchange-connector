package lighter

import (
	"fmt"
	"time"

	"github.com/elliottech/lighter-go/client"
	"github.com/elliottech/lighter-go/types"
	"github.com/elliottech/lighter-go/types/txtypes"
)

const defaultAuthTokenLifetime = 7 * time.Hour

// SignerConfig identifies the API key lane a Signer signs for.
type SignerConfig struct {
	APIKey       string // hex private key, with or without 0x: 32-byte ECDSA or 40-byte legacy Schnorr
	AccountIndex int64
	APIKeyIndex  uint8
	ChainID      uint32
}

// Signer builds and signs L2 transactions offline. It owns no HTTP client and
// never fetches a nonce: every call takes its nonce from TxOptions.
type Signer struct {
	tx           *client.TxClient
	accountIndex int64
	apiKeyIndex  uint8
	chainID      uint32
}

// NewSigner builds a Signer for one API key lane.
func NewSigner(cfg SignerConfig) (*Signer, error) {
	if cfg.ChainID == 0 {
		return nil, &ConfigError{Reason: "missing chain id"}
	}
	if cfg.AccountIndex < 0 || cfg.AccountIndex > txtypes.MaxAccountIndex {
		return nil, &ConfigError{Reason: fmt.Sprintf("account index %d is out of range", cfg.AccountIndex)}
	}
	if cfg.APIKeyIndex > txtypes.MaxApiKeyIndex {
		return nil, &ConfigError{Reason: fmt.Sprintf("api key index %d is out of range", cfg.APIKeyIndex)}
	}
	tx, err := client.NewTxClient(nil, cfg.APIKey, cfg.AccountIndex, cfg.APIKeyIndex, cfg.ChainID)
	if err != nil {
		return nil, &ConfigError{Reason: "api key: " + err.Error()}
	}
	return &Signer{
		tx:           tx,
		accountIndex: cfg.AccountIndex,
		apiKeyIndex:  cfg.APIKeyIndex,
		chainID:      cfg.ChainID,
	}, nil
}

// AccountIndex is the account the signer signs for.
func (s *Signer) AccountIndex() int64 { return s.accountIndex }

// APIKeyIndex is the API key index the signer signs with.
func (s *Signer) APIKeyIndex() uint8 { return s.apiKeyIndex }

// ChainID is the signing chain ID.
func (s *Signer) ChainID() uint32 { return s.chainID }

// AuthToken signs the account read credential valid until deadline; the zero
// time selects the venue default of 7 hours from now.
func (s *Signer) AuthToken(deadline time.Time) (string, error) {
	if deadline.IsZero() {
		deadline = time.Now().Add(defaultAuthTokenLifetime)
	}
	token, err := s.tx.GetAuthToken(deadline)
	if err != nil {
		return "", fmt.Errorf("lighter: sign auth token: %w", err)
	}
	return token, nil
}

// TxOptions are the fields a signed transaction does not derive from its
// request: the nonce, the expiry and the optional L2 attributes.
type TxOptions struct {
	Nonce      int64 // from the NonceLane
	ExpiredAt  int64 // ms since epoch; 0 selects the SDK default of now + 10 minutes
	Attributes *TxAttributes
}

// TxAttributes are the optional L2 transaction attributes; a nil field is
// omitted from the signed transaction.
type TxAttributes struct {
	IntegratorAccountIndex *int64
	IntegratorTakerFee     *uint32
	IntegratorMakerFee     *uint32
	SkipNonce              *uint8
	CancelAllMarketIndex   *int64
	SelfTradeBehaviorMode  *uint8
	SelfTradeEqualityMode  *uint8
	OrderVersion           *int64
}

// OrderRequest is an order in exact decimal strings at the market's decimals.
type OrderRequest struct {
	MarketIndex      int64
	ClientOrderIndex int64
	Side             Side
	Type             OrderType
	TimeInForce      TimeInForce
	Price            string
	Size             string
	ReduceOnly       bool
	TriggerPrice     string
	OrderExpiry      int64 // ms since epoch; 0 when the venue takes none
	Decimals         Decimals
}

// CancelOrderRequest cancels one order by market and index.
type CancelOrderRequest struct {
	MarketIndex int64
	OrderIndex  int64 // client order index or order index
}

// CancelAllRequest selects what a cancel-all cancels: immediate, scheduled at
// Time, or an abort of a scheduled cancel-all.
type CancelAllRequest struct {
	TimeInForce CancelAllTimeInForce
	Time        int64 // ms since epoch, required for CancelAllScheduled
}

// ModifyOrderRequest replaces the price and size of one resting order.
type ModifyOrderRequest struct {
	MarketIndex  int64
	Index        int64 // client order index or order index
	Price        string
	Size         string
	TriggerPrice string
	Decimals     Decimals
}

// SignCreateOrder signs one L2CreateOrder transaction.
func (s *Signer) SignCreateOrder(req OrderRequest, opts TxOptions) (*SignedTx, error) {
	sdkReq, err := req.sdk()
	if err != nil {
		return nil, err
	}
	ops, err := opts.sdk(s.accountIndex, s.apiKeyIndex)
	if err != nil {
		return nil, err
	}
	info, err := s.tx.GetCreateOrderTransaction(sdkReq, ops)
	if err != nil {
		return nil, &ValidationError{Reason: err.Error()}
	}
	return signedTx(opts.Nonce, info)
}

// SignCreateGroupedOrders signs one L2CreateGroupedOrders transaction: two or
// three orders linked by grouping.
func (s *Signer) SignCreateGroupedOrders(grouping GroupingType, orders []OrderRequest, opts TxOptions) (*SignedTx, error) {
	if len(orders) < 2 {
		return nil, invalidf("grouped orders need at least 2 orders, got %d", len(orders))
	}
	if len(orders) > int(txtypes.MaxGroupedOrderCount) {
		return nil, invalidf("grouped orders take at most %d orders, got %d", txtypes.MaxGroupedOrderCount, len(orders))
	}
	sdkOrders := make([]*types.CreateOrderTxReq, 0, len(orders))
	for _, order := range orders {
		sdkReq, err := order.sdk()
		if err != nil {
			return nil, err
		}
		sdkOrders = append(sdkOrders, sdkReq)
	}
	ops, err := opts.sdk(s.accountIndex, s.apiKeyIndex)
	if err != nil {
		return nil, err
	}
	info, err := s.tx.GetCreateGroupedOrdersTransaction(&types.CreateGroupedOrdersTxReq{
		GroupingType: uint8(grouping),
		Orders:       sdkOrders,
	}, ops)
	if err != nil {
		return nil, &ValidationError{Reason: err.Error()}
	}
	return signedTx(opts.Nonce, info)
}

// SignCancelOrder signs one L2CancelOrder transaction.
func (s *Signer) SignCancelOrder(req CancelOrderRequest, opts TxOptions) (*SignedTx, error) {
	ops, err := opts.sdk(s.accountIndex, s.apiKeyIndex)
	if err != nil {
		return nil, err
	}
	info, err := s.tx.GetCancelOrderTransaction(&types.CancelOrderTxReq{
		MarketIndex: req.MarketIndex,
		Index:       req.OrderIndex,
	}, ops)
	if err != nil {
		return nil, &ValidationError{Reason: err.Error()}
	}
	return signedTx(opts.Nonce, info)
}

// SignCancelAllOrders signs one L2CancelAllOrders transaction.
func (s *Signer) SignCancelAllOrders(req CancelAllRequest, opts TxOptions) (*SignedTx, error) {
	ops, err := opts.sdk(s.accountIndex, s.apiKeyIndex)
	if err != nil {
		return nil, err
	}
	info, err := s.tx.GetCancelAllOrdersTransaction(&types.CancelAllOrdersTxReq{
		TimeInForce: uint8(req.TimeInForce),
		Time:        req.Time,
	}, ops)
	if err != nil {
		return nil, &ValidationError{Reason: err.Error()}
	}
	return signedTx(opts.Nonce, info)
}

// SignModifyOrder signs one L2ModifyOrder transaction.
func (s *Signer) SignModifyOrder(req ModifyOrderRequest, opts TxOptions) (*SignedTx, error) {
	price, err := ScalePrice(req.Price, req.Decimals.Price)
	if err != nil {
		return nil, err
	}
	size, err := ScaleSize(req.Size, req.Decimals.Size)
	if err != nil {
		return nil, err
	}
	trigger, err := scaleOptionalPrice(req.TriggerPrice, req.Decimals.Price)
	if err != nil {
		return nil, err
	}
	ops, err := opts.sdk(s.accountIndex, s.apiKeyIndex)
	if err != nil {
		return nil, err
	}
	info, err := s.tx.GetModifyOrderTransaction(&types.ModifyOrderTxReq{
		MarketIndex:  req.MarketIndex,
		Index:        req.Index,
		BaseAmount:   size,
		Price:        price,
		TriggerPrice: trigger,
	}, ops)
	if err != nil {
		return nil, &ValidationError{Reason: err.Error()}
	}
	return signedTx(opts.Nonce, info)
}

func (r OrderRequest) sdk() (*types.CreateOrderTxReq, error) {
	if r.Side != SideBuy && r.Side != SideSell {
		return nil, invalidf("side %d is neither buy nor sell", r.Side)
	}
	price, err := ScalePrice(r.Price, r.Decimals.Price)
	if err != nil {
		return nil, err
	}
	size, err := ScaleSize(r.Size, r.Decimals.Size)
	if err != nil {
		return nil, err
	}
	trigger, err := scaleOptionalPrice(r.TriggerPrice, r.Decimals.Price)
	if err != nil {
		return nil, err
	}
	return &types.CreateOrderTxReq{
		MarketIndex:      r.MarketIndex,
		ClientOrderIndex: r.ClientOrderIndex,
		BaseAmount:       size,
		Price:            price,
		IsAsk:            uint8(r.Side),
		Type:             uint8(r.Type),
		TimeInForce:      uint8(r.TimeInForce),
		ReduceOnly:       reduceOnlyFlag(r.ReduceOnly),
		TriggerPrice:     trigger,
		OrderExpiry:      r.OrderExpiry,
	}, nil
}

func (o TxOptions) sdk(accountIndex int64, apiKeyIndex uint8) (*types.TransactOpts, error) {
	if o.Nonce < 0 || o.Nonce > MaxNonce {
		return nil, invalidf("nonce %d is outside [0, %d]", o.Nonce, MaxNonce)
	}
	nonce := o.Nonce
	acct := accountIndex
	keyIdx := apiKeyIndex
	return &types.TransactOpts{
		FromAccountIndex: &acct,
		ApiKeyIndex:      &keyIdx,
		ExpiredAt:        o.ExpiredAt,
		Nonce:            &nonce,
		TxAttributes:     o.Attributes.sdk(),
	}, nil
}

func (a *TxAttributes) sdk() *types.L2TxAttributes {
	if a == nil {
		return nil
	}
	return &types.L2TxAttributes{
		IntegratorAccountIndex: a.IntegratorAccountIndex,
		IntegratorTakerFee:     a.IntegratorTakerFee,
		IntegratorMakerFee:     a.IntegratorMakerFee,
		SkipNonce:              a.SkipNonce,
		CancelAllMarketIndex:   a.CancelAllMarketIndex,
		SelfTradeBehaviorMode:  a.SelfTradeBehaviorMode,
		SelfTradeEqualityMode:  a.SelfTradeEqualityMode,
		OrderVersion:           a.OrderVersion,
	}
}

func signedTx(nonce int64, info txtypes.TxInfo) (*SignedTx, error) {
	txInfo, err := info.GetTxInfo()
	if err != nil {
		return nil, fmt.Errorf("lighter: encode signed transaction: %w", err)
	}
	return &SignedTx{
		TxType: info.GetTxType(),
		TxInfo: txInfo,
		TxHash: info.GetTxHash(),
		Nonce:  nonce,
	}, nil
}
