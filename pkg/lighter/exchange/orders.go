package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	"github.com/elliottech/lighter-go/types"
	"github.com/elliottech/lighter-go/types/txtypes"
)

type respSendTx struct {
	Code                     int    `json:"code"`
	Message                  string `json:"message"`
	TxHash                   string `json:"tx_hash"`
	PredictedExecutionTimeMs int64  `json:"predicted_execution_time_ms"`
}

type respSendTxBatch struct {
	Code                     int      `json:"code"`
	Message                  string   `json:"message"`
	TxHash                   []string `json:"tx_hash"`
	PredictedExecutionTimeMs int64    `json:"predicted_execution_time_ms"`
}

type submission struct {
	accepted    bool
	hashes      []string
	predictedMs int64
	code        int
	message     string
	sentAt      time.Time
	ackAt       time.Time
}

// Place signs one L2CreateOrder with the lane's next nonce and submits it to sendTx.
func (c *Client) Place(ctx context.Context, req OrderRequest) (Result, error) {
	native, err := c.orderRequest(req)
	if err != nil {
		return Result{}, err
	}
	return c.submitOne(ctx, lighter.TxCreateOrder, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			return c.signer.SignCreateOrder(native, lighter.TxOptions{Nonce: nonce})
		})
	})
}

// PlaceOrders signs every order with consecutive lane nonces and submits them
// as one sendTxBatch; one result per order, in request order.
func (c *Client) PlaceOrders(ctx context.Context, reqs []OrderRequest) ([]Result, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if len(reqs) > lighter.MaxBatchSize {
		return nil, invalidf("sendTxBatch takes at most %d orders, got %d", lighter.MaxBatchSize, len(reqs))
	}
	natives := make([]lighter.OrderRequest, len(reqs))
	for i, req := range reqs {
		native, err := c.orderRequest(req)
		if err != nil {
			return nil, err
		}
		natives[i] = native
	}
	txTypes := make([]lighter.TxType, len(natives))
	for i := range txTypes {
		txTypes[i] = lighter.TxCreateOrder
	}
	return c.submitBatch(ctx, txTypes, func() ([]*lighter.SignedTx, error) {
		return c.signBatchWithLane(len(natives), func(first int64) ([]*lighter.SignedTx, error) {
			transactions := make([]*lighter.SignedTx, len(natives))
			for i, native := range natives {
				tx, err := c.signer.SignCreateOrder(native, lighter.TxOptions{Nonce: first + int64(i)})
				if err != nil {
					return nil, err
				}
				transactions[i] = tx
			}
			return transactions, nil
		})
	})
}

// PlaceGrouped signs one L2CreateGroupedOrders transaction over 2 or 3 orders
// and submits it to sendTx; one result per order the venue reports.
func (c *Client) PlaceGrouped(ctx context.Context, grouping lighter.GroupingType, reqs []OrderRequest) ([]Result, error) {
	if len(reqs) < 2 || len(reqs) > int(txtypes.MaxGroupedOrderCount) {
		return nil, invalidf("grouped orders take 2 to %d orders, got %d", txtypes.MaxGroupedOrderCount, len(reqs))
	}
	natives := make([]lighter.OrderRequest, len(reqs))
	for i, req := range reqs {
		native, err := c.orderRequest(req)
		if err != nil {
			return nil, err
		}
		natives[i] = native
	}
	return c.submitMany(ctx, lighter.TxCreateGroupedOrders, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			return c.signer.SignCreateGroupedOrders(grouping, natives, lighter.TxOptions{Nonce: nonce})
		})
	})
}

// Cancel signs one L2CancelOrder and submits it to sendTx. OrderIndex is the
// client order index or the venue order index.
func (c *Client) Cancel(ctx context.Context, req CancelRequest) (Result, error) {
	if err := validateCancel(req); err != nil {
		return Result{}, err
	}
	return c.submitOne(ctx, lighter.TxCancelOrder, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			return c.signer.SignCancelOrder(lighter.CancelOrderRequest{MarketIndex: req.MarketIndex, OrderIndex: req.OrderIndex}, lighter.TxOptions{Nonce: nonce})
		})
	})
}

// CancelOrders signs one L2CancelOrder per request with consecutive lane
// nonces and submits them as one sendTxBatch; one result per request, in order.
func (c *Client) CancelOrders(ctx context.Context, reqs []CancelRequest) ([]Result, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if len(reqs) > lighter.MaxBatchSize {
		return nil, invalidf("sendTxBatch takes at most %d cancels, got %d", lighter.MaxBatchSize, len(reqs))
	}
	for _, req := range reqs {
		if err := validateCancel(req); err != nil {
			return nil, err
		}
	}
	txTypes := make([]lighter.TxType, len(reqs))
	for i := range txTypes {
		txTypes[i] = lighter.TxCancelOrder
	}
	return c.submitBatch(ctx, txTypes, func() ([]*lighter.SignedTx, error) {
		return c.signBatchWithLane(len(reqs), func(first int64) ([]*lighter.SignedTx, error) {
			transactions := make([]*lighter.SignedTx, len(reqs))
			for i, req := range reqs {
				tx, err := c.signer.SignCancelOrder(lighter.CancelOrderRequest{MarketIndex: req.MarketIndex, OrderIndex: req.OrderIndex}, lighter.TxOptions{Nonce: first + int64(i)})
				if err != nil {
					return nil, err
				}
				transactions[i] = tx
			}
			return transactions, nil
		})
	})
}

// CancelAll signs one L2CancelAllOrders and submits it to sendTx. A cancel-all
// scoped to one market must be immediate; only a scheduled cancel-all carries
// a time.
func (c *Client) CancelAll(ctx context.Context, req CancelAllRequest) (Result, error) {
	if req.MarketIndex != nil && req.TimeInForce != lighter.CancelAllImmediate {
		return Result{}, invalidf("a cancel-all scoped to market %d must be immediate", *req.MarketIndex)
	}
	if req.TimeInForce == lighter.CancelAllScheduled && req.Time <= 0 {
		return Result{}, invalidf("scheduled cancel-all needs its time in ms")
	}
	if req.TimeInForce != lighter.CancelAllScheduled && req.Time != 0 {
		return Result{}, invalidf("only a scheduled cancel-all carries a time")
	}
	return c.submitOne(ctx, lighter.TxCancelAllOrders, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			options := lighter.TxOptions{Nonce: nonce}
			if req.MarketIndex != nil {
				options.Attributes = &lighter.TxAttributes{CancelAllMarketIndex: req.MarketIndex}
			}
			return c.signer.SignCancelAllOrders(lighter.CancelAllRequest{TimeInForce: req.TimeInForce, Time: req.Time}, options)
		})
	})
}

// Modify signs one L2ModifyOrder and submits it to sendTx.
func (c *Client) Modify(ctx context.Context, req ModifyRequest) (Result, error) {
	decimals, err := c.decimals(req.MarketIndex)
	if err != nil {
		return Result{}, err
	}
	if _, err := lighter.ScalePrice(req.Price, decimals.Price); err != nil {
		return Result{}, err
	}
	if _, err := lighter.ScaleSize(req.Size, decimals.Size); err != nil {
		return Result{}, err
	}
	if strings.TrimSpace(req.TriggerPrice) != "" {
		if _, err := lighter.ScalePrice(req.TriggerPrice, decimals.Price); err != nil {
			return Result{}, err
		}
	}
	return c.submitOne(ctx, lighter.TxModifyOrder, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			return c.signer.SignModifyOrder(lighter.ModifyOrderRequest{
				MarketIndex:  req.MarketIndex,
				Index:        req.Index,
				Price:        req.Price,
				Size:         req.Size,
				TriggerPrice: req.TriggerPrice,
				Decimals:     decimals,
			}, lighter.TxOptions{Nonce: nonce})
		})
	})
}

// SetLeverage signs one L2UpdateLeverage and submits it to sendTx. The
// initial margin fraction is in basis points of 10,000: 1000 is 10x.
func (c *Client) SetLeverage(ctx context.Context, req LeverageRequest) (Result, error) {
	market, ok := c.markets[req.MarketIndex]
	if !ok {
		return Result{}, invalidf("unknown market index %d", req.MarketIndex)
	}
	if market.MarketType != "perp" {
		return Result{}, invalidf("market %d is %s, not a perp market", req.MarketIndex, market.MarketType)
	}
	if req.MarginMode != MarginCross && req.MarginMode != MarginIsolated {
		return Result{}, invalidf("margin mode %d is neither cross nor isolated", req.MarginMode)
	}
	if req.InitialMarginFraction == 0 || int64(req.InitialMarginFraction) > txtypes.MarginFractionTick {
		return Result{}, invalidf("initial margin fraction %d is outside 1..%d", req.InitialMarginFraction, txtypes.MarginFractionTick)
	}
	return c.submitOne(ctx, lighter.TxUpdateLeverage, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			info, err := c.account.GetUpdateLeverageTransaction(&types.UpdateLeverageTxReq{
				MarketIndex:           req.MarketIndex,
				InitialMarginFraction: req.InitialMarginFraction,
				MarginMode:            uint8(req.MarginMode),
			}, c.transactOpts(nonce))
			if err != nil {
				return nil, &lighter.ValidationError{Reason: err.Error()}
			}
			return signedTx(info, nonce)
		})
	})
}

// UpdateMargin signs one L2UpdateMargin and submits it to sendTx. Amount is an
// exact USDC decimal string at 6 decimals.
func (c *Client) UpdateMargin(ctx context.Context, req MarginRequest) (Result, error) {
	if _, ok := c.markets[req.MarketIndex]; !ok {
		return Result{}, invalidf("unknown market index %d", req.MarketIndex)
	}
	if req.Direction != MarginRemove && req.Direction != MarginAdd {
		return Result{}, invalidf("margin direction %d is neither add nor remove", req.Direction)
	}
	amount, err := scaleDecimal(req.Amount, usdcDecimals, txtypes.MaxTransferAmount)
	if err != nil {
		return Result{}, err
	}
	return c.submitOne(ctx, lighter.TxUpdateMargin, func() (*lighter.SignedTx, error) {
		return c.signWithLane(func(nonce int64) (*lighter.SignedTx, error) {
			info, err := c.account.GetUpdateMarginTransaction(&types.UpdateMarginTxReq{
				MarketIndex: req.MarketIndex,
				USDCAmount:  amount,
				Direction:   uint8(req.Direction),
			}, c.transactOpts(nonce))
			if err != nil {
				return nil, &lighter.ValidationError{Reason: err.Error()}
			}
			return signedTx(info, nonce)
		})
	})
}

// signWithLane signs at the lane's next nonce and advances the lane only once
// signing succeeded, so a locally rejected request consumes no nonce.
func (c *Client) signWithLane(sign func(nonce int64) (*lighter.SignedTx, error)) (*lighter.SignedTx, error) {
	lane := c.NonceLane()
	candidate, err := lane.Peek()
	if err != nil {
		return nil, err
	}
	signed, err := sign(candidate)
	if err != nil {
		return nil, err
	}
	next, err := lane.Next()
	if err != nil {
		return nil, err
	}
	if next == candidate {
		return signed, nil
	}
	return sign(next)
}

// signBatchWithLane signs n consecutive lane nonces and advances the lane only
// once every transaction signed, so a locally rejected batch consumes no nonce.
func (c *Client) signBatchWithLane(n int, sign func(first int64) ([]*lighter.SignedTx, error)) ([]*lighter.SignedTx, error) {
	lane := c.NonceLane()
	candidate, err := lane.Peek()
	if err != nil {
		return nil, err
	}
	signed, err := sign(candidate)
	if err != nil {
		return nil, err
	}
	first, err := lane.NextN(n)
	if err != nil {
		return nil, err
	}
	if first == candidate {
		return signed, nil
	}
	return sign(first)
}

// Tx reads one transaction by hash from GET /api/v1/tx.
func (c *Client) Tx(ctx context.Context, hash string) (Tx, error) {
	query := url.Values{}
	query.Set("by", "hash")
	query.Set("value", hash)
	var out Tx
	err := c.quota.Do(ctx, lighter.Action{Endpoint: "tx"}, func(ctx context.Context) error {
		var attempt Tx
		if err := c.getQuery(ctx, "/tx", query, &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return Tx{}, err
	}
	if out.Code != venueOK {
		return Tx{}, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	return out, nil
}

func (c *Client) orderRequest(req OrderRequest) (lighter.OrderRequest, error) {
	decimals, err := c.decimals(req.MarketIndex)
	if err != nil {
		return lighter.OrderRequest{}, err
	}
	if req.Side != lighter.SideBuy && req.Side != lighter.SideSell {
		return lighter.OrderRequest{}, invalidf("side %d is neither buy nor sell", req.Side)
	}
	if _, err := lighter.ScalePrice(req.Price, decimals.Price); err != nil {
		return lighter.OrderRequest{}, err
	}
	if _, err := lighter.ScaleSize(req.Size, decimals.Size); err != nil {
		return lighter.OrderRequest{}, err
	}
	if strings.TrimSpace(req.TriggerPrice) != "" {
		if _, err := lighter.ScalePrice(req.TriggerPrice, decimals.Price); err != nil {
			return lighter.OrderRequest{}, err
		}
	}
	return lighter.OrderRequest{
		MarketIndex:      req.MarketIndex,
		ClientOrderIndex: req.ClientOrderIndex,
		Side:             req.Side,
		Type:             req.Type,
		TimeInForce:      req.TimeInForce,
		Price:            req.Price,
		Size:             req.Size,
		ReduceOnly:       req.ReduceOnly,
		TriggerPrice:     req.TriggerPrice,
		OrderExpiry:      req.OrderExpiry,
		Decimals:         decimals,
	}, nil
}

func (c *Client) decimals(marketIndex int64) (lighter.Decimals, error) {
	market, ok := c.markets[marketIndex]
	if !ok {
		return lighter.Decimals{}, invalidf("unknown market index %d", marketIndex)
	}
	return lighter.Decimals{Price: market.PriceDecimals, Size: market.SizeDecimals}, nil
}

func validateCancel(req CancelRequest) error {
	if req.OrderIndex <= 0 {
		return invalidf("order index %d is not positive", req.OrderIndex)
	}
	return nil
}

func (c *Client) transactOpts(nonce int64) *types.TransactOpts {
	account := c.accountIndex
	apiKeyIndex := c.apiKeyIndex
	return &types.TransactOpts{FromAccountIndex: &account, ApiKeyIndex: &apiKeyIndex, Nonce: &nonce}
}

func signedTx(info txtypes.TxInfo, nonce int64) (*lighter.SignedTx, error) {
	encoded, err := info.GetTxInfo()
	if err != nil {
		return nil, fmt.Errorf("lighter: encode signed transaction: %w", err)
	}
	return &lighter.SignedTx{TxType: info.GetTxType(), TxInfo: encoded, TxHash: info.GetTxHash(), Nonce: nonce}, nil
}

func (c *Client) submitOne(ctx context.Context, txType lighter.TxType, prepare func() (*lighter.SignedTx, error)) (Result, error) {
	sub, signed, err := c.postOne(ctx, txType, prepare)
	if err != nil {
		if signed == nil {
			return Result{}, err
		}
		return failedItem(signed, sub, err)
	}
	if !sub.accepted {
		return refusedItem(signed, sub), nil
	}
	results, err := c.resolveSigned(ctx, signed, sub)
	if err != nil {
		return unknownItem(signed, sub, err), err
	}
	if len(results) == 0 {
		missing := &UncertainError{Reason: "transaction carried no result items"}
		return unknownItem(signed, sub, missing), missing
	}
	return results[0], nil
}

func (c *Client) submitMany(ctx context.Context, txType lighter.TxType, prepare func() (*lighter.SignedTx, error)) ([]Result, error) {
	sub, signed, err := c.postOne(ctx, txType, prepare)
	if err != nil {
		if signed == nil {
			return nil, err
		}
		res, failed := failedItem(signed, sub, err)
		return []Result{res}, failed
	}
	if !sub.accepted {
		return []Result{refusedItem(signed, sub)}, nil
	}
	results, err := c.resolveSigned(ctx, signed, sub)
	if err != nil {
		return []Result{unknownItem(signed, sub, err)}, err
	}
	return results, nil
}

// postOne charges action for sendTx and runs prepare on the first attempt only,
// so a local quota refusal hands out no nonce and a retry after a venue rate
// limit resends the same signed transaction.
func (c *Client) postOne(ctx context.Context, txType lighter.TxType, prepare func() (*lighter.SignedTx, error)) (submission, *lighter.SignedTx, error) {
	action := lighter.Action{Endpoint: "sendTx", TxTypes: []lighter.TxType{txType}}
	form := url.Values{}
	var signed *lighter.SignedTx
	var out respSendTx
	sub := submission{}
	err := c.quota.Do(ctx, action, func(ctx context.Context) error {
		if signed == nil {
			tx, err := prepare()
			if err != nil {
				return err
			}
			signed = tx
			form.Set("tx_type", strconv.FormatUint(uint64(tx.TxType), 10))
			form.Set("tx_info", tx.TxInfo)
		}
		sub.sentAt = time.Now().UTC()
		var attempt respSendTx
		if err := c.postForm(ctx, "/sendTx", form, &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	sub.ackAt = time.Now().UTC()
	if err != nil {
		return sub, signed, err
	}
	switch {
	case out.Code == venueOK:
		sub.accepted = true
		sub.predictedMs = out.PredictedExecutionTimeMs
		if out.TxHash != "" {
			sub.hashes = []string{out.TxHash}
		}
	case isRateLimitCode(out.Code):
		return sub, signed, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	default:
		sub.code, sub.message = out.Code, out.Message
	}
	return sub, signed, nil
}

// submitBatch charges one sendTxBatch request and runs prepare on the first
// attempt only, so a local quota refusal hands out no nonce and a retry after a
// venue rate limit resends the same signed transactions.
func (c *Client) submitBatch(ctx context.Context, txTypes []lighter.TxType, prepare func() ([]*lighter.SignedTx, error)) ([]Result, error) {
	action := lighter.Action{Endpoint: "sendTxBatch", TxTypes: txTypes}
	form := url.Values{}
	var signed []*lighter.SignedTx
	var out respSendTxBatch
	sub := submission{}
	err := c.quota.Do(ctx, action, func(ctx context.Context) error {
		if signed == nil {
			transactions, err := prepare()
			if err != nil {
				return err
			}
			codes := make([]int, len(transactions))
			infos := make([]string, len(transactions))
			for i, tx := range transactions {
				codes[i] = int(tx.TxType)
				infos[i] = tx.TxInfo
			}
			encodedTypes, err := json.Marshal(codes)
			if err != nil {
				return invalidf("encode tx_types: %v", err)
			}
			encodedInfos, err := json.Marshal(infos)
			if err != nil {
				return invalidf("encode tx_infos: %v", err)
			}
			signed = transactions
			form.Set("tx_types", string(encodedTypes))
			form.Set("tx_infos", string(encodedInfos))
		}
		sub.sentAt = time.Now().UTC()
		var attempt respSendTxBatch
		if err := c.postForm(ctx, "/sendTxBatch", form, &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	sub.ackAt = time.Now().UTC()
	if err != nil {
		if signed == nil {
			return nil, err
		}
		if code, reason, ok := venueRefusal(err); ok {
			return refusedBatch(signed, code, reason, sub), nil
		}
		if IsUncertain(err) {
			return unknownBatch(signed, err.Error(), sub), uncertain(err)
		}
		return nil, err
	}
	if out.Code != venueOK {
		if isRateLimitCode(out.Code) {
			return nil, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
		}
		return refusedBatch(signed, out.Code, out.Message, sub), nil
	}
	if len(out.TxHash) != len(signed) {
		mismatch := &UncertainError{Reason: "sendTxBatch tx hash count mismatch"}
		return unknownBatch(signed, "venue returned "+strconv.Itoa(len(out.TxHash))+" tx hashes for "+strconv.Itoa(len(signed))+" transactions", sub), mismatch
	}
	results := make([]Result, 0, len(signed))
	var firstError error
	for i, tx := range signed {
		hash := out.TxHash[i]
		item := submission{hashes: []string{hash}, predictedMs: out.PredictedExecutionTimeMs, sentAt: sub.sentAt, ackAt: sub.ackAt}
		wait := time.Duration(0)
		if i == 0 {
			wait = c.firstConfirmWait(out.PredictedExecutionTimeMs)
		}
		items, err := c.resolveHash(ctx, hash, out.PredictedExecutionTimeMs, wait, sub.sentAt, sub.ackAt)
		if err != nil {
			results = append(results, unknownItem(tx, item, err))
			if firstError == nil {
				firstError = uncertain(err)
			}
			continue
		}
		results = append(results, items...)
	}
	return results, firstError
}

func (c *Client) resolveSigned(ctx context.Context, signed *lighter.SignedTx, sub submission) ([]Result, error) {
	hash := submittedHash(signed, sub)
	if hash == "" {
		return nil, &UncertainError{Reason: "venue accepted the transaction without a tx hash"}
	}
	return c.resolveHash(ctx, hash, sub.predictedMs, c.firstConfirmWait(sub.predictedMs), sub.sentAt, sub.ackAt)
}

func (c *Client) resolveHash(ctx context.Context, hash string, predictedMs int64, initialWait time.Duration, sentAt, ackAt time.Time) ([]Result, error) {
	tx, err := c.confirm(ctx, hash, c.confirmBudget(predictedMs), initialWait)
	if err != nil {
		return nil, err
	}
	results, err := c.resultsFromTx(tx, sentAt, ackAt)
	if err != nil {
		return nil, err
	}
	for i := range results {
		if results[i].TxHash == "" {
			results[i].TxHash = hash
		}
	}
	return results, nil
}

func submittedHash(signed *lighter.SignedTx, sub submission) string {
	if len(sub.hashes) > 0 && sub.hashes[0] != "" {
		return sub.hashes[0]
	}
	return signed.TxHash
}

func (c *Client) confirmBudget(predictedMs int64) time.Duration {
	budget := c.confirmTimeout
	if predicted := time.Duration(predictedMs) * time.Millisecond; predicted > budget {
		budget = predicted
	}
	return budget
}

func (c *Client) firstConfirmWait(predictedMs int64) time.Duration {
	if predictedMs <= 0 {
		return c.confirmInterval
	}
	return time.Duration(predictedMs) * time.Millisecond
}

func (c *Client) confirm(ctx context.Context, hash string, budget time.Duration, initialWait time.Duration) (Tx, error) {
	deadline := time.Now().Add(budget)
	wait := initialWait
	for {
		if wait > 0 {
			if err := sleepCtx(ctx, wait); err != nil {
				return Tx{}, &UncertainError{Reason: "confirmation interrupted", Err: err}
			}
		}
		tx, readErr := c.Tx(ctx, hash)
		if readErr == nil && tx.Status != TxStatusPending {
			return tx, nil
		}
		if IsRateLimited(readErr) {
			return Tx{}, &UncertainError{Reason: "transaction " + hash + " status read was rate limited", Err: readErr}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Tx{}, &UncertainError{Reason: "confirmation interrupted", Err: ctxErr}
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if readErr != nil {
				return Tx{}, &UncertainError{Reason: "transaction " + hash + " could not be read", Err: readErr}
			}
			return Tx{}, &UncertainError{Reason: "transaction " + hash + " is still pending after " + budget.String()}
		}
		wait = c.confirmInterval
		if wait > remaining {
			wait = remaining
		}
	}
}

func (c *Client) resultsFromTx(tx Tx, sentAt, ackAt time.Time) ([]Result, error) {
	base := Result{TxHash: tx.Hash, TxType: tx.Type, Nonce: tx.Nonce, SentAt: sentAt, AckAt: ackAt}
	if tx.Status == TxStatusFailed {
		base.Status = StatusRejected
		base.Reason = eventAppError(tx.EventInfo)
		if base.Reason == "" {
			base.Reason = "transaction failed"
		}
		return []Result{base}, nil
	}
	switch tx.Type {
	case txtypes.TxTypeL2CreateOrder, txtypes.TxTypeL2CreateGroupedOrders:
		return c.orderResults(tx.EventInfo, base)
	case txtypes.TxTypeL2CancelOrder:
		return c.cancelResults(tx.EventInfo, base)
	case txtypes.TxTypeL2ModifyOrder:
		return c.modifyResults(tx.EventInfo, base)
	case txtypes.TxTypeL2CancelAllOrders:
		return []Result{plainResult(base, StatusCanceled, tx.EventInfo)}, nil
	case txtypes.TxTypeL2UpdateLeverage, txtypes.TxTypeL2UpdateMargin:
		return []Result{plainResult(base, StatusApplied, tx.EventInfo)}, nil
	default:
		return nil, &UncertainError{Reason: "transaction type " + strconv.Itoa(int(tx.Type)) + " has no result mapping"}
	}
}

func plainResult(base Result, status Status, eventInfo string) Result {
	if reason := eventAppError(eventInfo); reason != "" {
		base.Status = StatusRejected
		base.Reason = reason
		return base
	}
	base.Status = status
	return base
}

type orderFills struct {
	result    Result
	marketID  int64
	filled    int64
	quote     *big.Int
	remaining *int64
}

func (f *orderFills) mark(status Status, reason string) {
	if status == StatusResting && f.result.Status == StatusFilled {
		return
	}
	f.result.Status = status
	f.result.Reason = reason
}

func (c *Client) finishFills(f *orderFills) Result {
	if f.filled > 0 {
		f.result.FilledSize = c.decimalSize(f.marketID, f.filled)
		f.result.AvgPrice = c.decimalPrice(f.marketID, roundDiv(f.quote, f.filled))
	}
	if f.remaining != nil {
		f.result.RemainingSize = c.decimalSize(f.marketID, *f.remaining)
	}
	return f.result
}

func (c *Client) orderResults(eventInfo string, base Result) ([]Result, error) {
	executions, ok := decodeOrderExecutions(eventInfo)
	if !ok || len(executions) == 0 {
		return nil, &UncertainError{Reason: "executed transaction carries no decodable order event"}
	}
	accums := make([]*orderFills, 0, len(executions))
	byOrder := make(map[int64]*orderFills, len(executions))
	for _, exec := range executions {
		if exec.AppError != "" {
			rejected := base
			rejected.Status = StatusRejected
			rejected.Reason = exec.AppError
			accums = append(accums, &orderFills{result: rejected, marketID: exec.MarketID})
			continue
		}
		order := c.pickOrder(exec)
		if !orderDecoded(order) {
			return nil, &UncertainError{Reason: "order event carries no order of this account"}
		}
		status, reason, known := orderStatusOf(order.Status)
		if !known {
			return nil, &UncertainError{Reason: "unknown order status " + strconv.Itoa(int(order.Status))}
		}
		acc := byOrder[orderIdentity(order)]
		if acc == nil {
			acc = &orderFills{result: base, marketID: exec.MarketID, quote: new(big.Int)}
			byOrder[orderIdentity(order)] = acc
			accums = append(accums, acc)
		}
		acc.mark(status, reason)
		acc.result.OrderIndex = order.OrderIndex
		acc.result.ClientOrderIndex = order.ClientOrderIndex
		acc.remaining = order.RemainingBaseAmount
		if exec.Trade != nil && exec.Trade.Size > 0 {
			acc.filled += exec.Trade.Size
			acc.quote.Add(acc.quote, tradeQuote(exec.Trade))
		}
	}
	results := make([]Result, 0, len(accums))
	for _, acc := range accums {
		results = append(results, c.finishFills(acc))
	}
	return results, nil
}

func orderIdentity(order *orderEvent) int64 {
	if order.OrderIndex != 0 {
		return order.OrderIndex
	}
	return order.ClientOrderIndex
}

func tradeQuote(trade *tradeEvent) *big.Int {
	quote := big.NewInt(int64(trade.Price))
	return quote.Mul(quote, big.NewInt(trade.Size))
}

func roundDiv(quote *big.Int, divisor int64) int64 {
	if divisor <= 0 || quote == nil {
		return 0
	}
	d := big.NewInt(divisor)
	rounded := new(big.Int).Add(quote, new(big.Int).Rsh(d, 1))
	return rounded.Quo(rounded, d).Int64()
}

func (c *Client) cancelResults(eventInfo string, base Result) ([]Result, error) {
	trimmed := strings.TrimSpace(eventInfo)
	if trimmed == "" {
		base.Status = StatusCanceled
		return []Result{base}, nil
	}
	var event cancelOrderEvent
	if err := json.Unmarshal([]byte(trimmed), &event); err != nil {
		return nil, &UncertainError{Reason: "cancel event is not decodable"}
	}
	base.OrderIndex = event.OrderIndex
	base.ClientOrderIndex = event.ClientOrderIndex
	if event.AppError != "" {
		base.Status = StatusRejected
		base.Reason = event.AppError
		return []Result{base}, nil
	}
	base.Status = StatusCanceled
	return []Result{base}, nil
}

func (c *Client) modifyResults(eventInfo string, base Result) ([]Result, error) {
	trimmed := strings.TrimSpace(eventInfo)
	if trimmed == "" {
		return nil, &UncertainError{Reason: "executed modify carries no event"}
	}
	var event modifyOrderEvent
	if err := json.Unmarshal([]byte(trimmed), &event); err != nil {
		return nil, &UncertainError{Reason: "modify event is not decodable"}
	}
	if event.AppError != "" {
		base.Status = StatusRejected
		base.Reason = event.AppError
		return []Result{base}, nil
	}
	if !orderDecoded(event.NewOrder) {
		return nil, &UncertainError{Reason: "modify event carries no new order"}
	}
	status, reason, known := orderStatusOf(event.NewOrder.Status)
	if !known {
		return nil, &UncertainError{Reason: "unknown order status " + strconv.Itoa(int(event.NewOrder.Status))}
	}
	base.Status = status
	base.Reason = reason
	base.OrderIndex = event.NewOrder.OrderIndex
	base.ClientOrderIndex = event.NewOrder.ClientOrderIndex
	if event.NewOrder.RemainingBaseAmount != nil {
		base.RemainingSize = c.decimalSize(event.MarketID, *event.NewOrder.RemainingBaseAmount)
	}
	return []Result{base}, nil
}

func refusedItem(signed *lighter.SignedTx, sub submission) Result {
	return Result{
		TxHash: submittedHash(signed, sub),
		TxType: signed.TxType,
		Nonce:  signed.Nonce,
		Status: StatusRejected,
		Code:   sub.code,
		Reason: sub.message,
		SentAt: sub.sentAt,
		AckAt:  sub.ackAt,
	}
}

func unknownItem(signed *lighter.SignedTx, sub submission, err error) Result {
	return Result{
		TxHash: submittedHash(signed, sub),
		TxType: signed.TxType,
		Nonce:  signed.Nonce,
		Status: StatusUnknown,
		Reason: err.Error(),
		SentAt: sub.sentAt,
		AckAt:  sub.ackAt,
	}
}

func failedItem(signed *lighter.SignedTx, sub submission, err error) (Result, error) {
	if code, reason, ok := venueRefusal(err); ok {
		return Result{
			TxHash: signed.TxHash,
			TxType: signed.TxType,
			Nonce:  signed.Nonce,
			Status: StatusRejected,
			Code:   code,
			Reason: reason,
			SentAt: sub.sentAt,
			AckAt:  sub.ackAt,
		}, nil
	}
	if IsUncertain(err) {
		return Result{
			TxHash: signed.TxHash,
			TxType: signed.TxType,
			Nonce:  signed.Nonce,
			Status: StatusUnknown,
			Reason: err.Error(),
			SentAt: sub.sentAt,
			AckAt:  sub.ackAt,
		}, uncertain(err)
	}
	return Result{}, err
}

func refusedBatch(signed []*lighter.SignedTx, code int, reason string, sub submission) []Result {
	results := make([]Result, 0, len(signed))
	for _, tx := range signed {
		results = append(results, Result{
			TxHash: tx.TxHash,
			TxType: tx.TxType,
			Nonce:  tx.Nonce,
			Status: StatusRejected,
			Code:   code,
			Reason: reason,
			SentAt: sub.sentAt,
			AckAt:  sub.ackAt,
		})
	}
	return results
}

func unknownBatch(signed []*lighter.SignedTx, reason string, sub submission) []Result {
	results := make([]Result, 0, len(signed))
	for _, tx := range signed {
		results = append(results, Result{
			TxHash: tx.TxHash,
			TxType: tx.TxType,
			Nonce:  tx.Nonce,
			Status: StatusUnknown,
			Reason: reason,
			SentAt: sub.sentAt,
			AckAt:  sub.ackAt,
		})
	}
	return results
}

func invalidf(format string, args ...any) error {
	return &lighter.ValidationError{Reason: fmt.Sprintf(format, args...)}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

const usdcDecimals = 6
