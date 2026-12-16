package futures

import (
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/math"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// Signer produces an Aster v3 request signature.
type Signer interface {
	// Signer is the API-wallet address sent as the `signer` parameter.
	Signer() string
	// Sign returns the signature over the urlencoded parameter string, and the
	// microsecond nonce. The signed text is the non-empty parts of param,
	// "nonce=<nonce>" and "signer=<Signer()>" joined with "&".
	// The request must send exactly the returned text plus "&signature=<signature>".
	Sign(param string) (nonce int64, signature string, err error)
}

const (
	asterSignName             = "AsterSignTransaction"
	asterSignVersion          = "1"
	asterSignChainID          = 1666
	asterSignVerifyingAddress = "0x0000000000000000000000000000000000000000"

	ethereumSignatureVOffset = 27
	addressHexLen            = 40
	privateKeyHexLen         = 64
)

// NewWalletSigner builds a Signer from an API-wallet address (0x + 40 hex) and
// its secp256k1 private key (0x + 64 hex).
func NewWalletSigner(address, privateKey string) (Signer, error) {
	wallet, err := parseAPIWalletAddress(address)
	if err != nil {
		return nil, err
	}
	key, err := parseAPIWalletKey(privateKey)
	if err != nil {
		return nil, err
	}
	derived := crypto.PubkeyToAddress(key.PublicKey)
	if derived != wallet {
		return nil, fmt.Errorf("aster futures: API-wallet address %s does not match the private key, which signs as %s", address, derived.Hex())
	}
	return &walletSigner{address: derived.Hex(), key: key}, nil
}

type walletSigner struct {
	address string
	key     *ecdsa.PrivateKey
	nonce   microsecondNonce
}

func (s *walletSigner) Signer() string { return s.address }

func (s *walletSigner) Sign(param string) (int64, string, error) {
	nonce := s.nonce.next()
	signature, err := s.signParam(param, nonce)
	if err != nil {
		return 0, "", err
	}
	return nonce, signature, nil
}

func (s *walletSigner) signParam(param string, nonce int64) (string, error) {
	hash, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signedParam(param, nonce, s.address)))
	if err != nil {
		return "", fmt.Errorf("aster futures: EIP-712 hash of the request: %w", err)
	}
	signature, err := crypto.Sign(hash, s.key)
	if err != nil {
		return "", fmt.Errorf("aster futures: EIP-712 signature: %w", err)
	}
	signature[64] += ethereumSignatureVOffset
	return hex.EncodeToString(signature), nil
}

// signedParam is the exact text the venue re-derives from the request: the
// urlencoded parameter set with nonce and signer appended, empty parts skipped
// so a parameterless route carries no leading separator (api-docs L388-398).
func signedParam(param string, nonce int64, signer string) string {
	parts := make([]string, 0, 3)
	for _, part := range [...]string{param, "nonce=" + strconv.FormatInt(nonce, 10), "signer=" + signer} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, "&")
}

func asterRequestTypedData(msg string) apitypes.TypedData {
	return apitypes.TypedData{
		Types: apitypes.Types{
			"EIP712Domain": {
				{Name: "name", Type: "string"},
				{Name: "version", Type: "string"},
				{Name: "chainId", Type: "uint256"},
				{Name: "verifyingContract", Type: "address"},
			},
			"Message": {{Name: "msg", Type: "string"}},
		},
		PrimaryType: "Message",
		Domain: apitypes.TypedDataDomain{
			Name:              asterSignName,
			Version:           asterSignVersion,
			ChainId:           math.NewHexOrDecimal256(asterSignChainID),
			VerifyingContract: asterSignVerifyingAddress,
		},
		Message: apitypes.TypedDataMessage{"msg": msg},
	}
}

func parseAPIWalletAddress(address string) (common.Address, error) {
	trimmed := trimHexPrefix(address)
	if len(trimmed) != addressHexLen {
		return common.Address{}, fmt.Errorf("aster futures: API-wallet address %q is not 0x followed by %d hex characters", address, addressHexLen)
	}
	raw, err := hex.DecodeString(trimmed)
	if err != nil {
		return common.Address{}, fmt.Errorf("aster futures: API-wallet address %q is not hex: %w", address, err)
	}
	return common.BytesToAddress(raw), nil
}

func parseAPIWalletKey(privateKey string) (*ecdsa.PrivateKey, error) {
	trimmed := trimHexPrefix(privateKey)
	if len(trimmed) != privateKeyHexLen {
		return nil, fmt.Errorf("aster futures: API-wallet private key is not 0x followed by %d hex characters, got %d characters", privateKeyHexLen, len(privateKey))
	}
	key, err := crypto.HexToECDSA(trimmed)
	if err != nil {
		return nil, fmt.Errorf("aster futures: API-wallet private key does not parse as secp256k1: %w", err)
	}
	return key, nil
}

func trimHexPrefix(encoded string) string {
	return strings.TrimPrefix(strings.TrimPrefix(encoded, "0x"), "0X")
}

// microsecondNonce mints strictly increasing microsecond timestamps without a
// lock: the venue keeps the last 100 nonces per agent address, so two requests
// in the same microsecond must never share a value.
type microsecondNonce struct {
	last atomic.Int64
}

func (n *microsecondNonce) next() int64 {
	for {
		previous := n.last.Load()
		next := time.Now().UnixMicro()
		if next <= previous {
			next = previous + 1
		}
		if n.last.CompareAndSwap(previous, next) {
			return next
		}
	}
}
