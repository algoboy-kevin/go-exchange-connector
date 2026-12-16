package futures

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// The venue documents this key pair as its own request example, and the key was
// confirmed to derive the signer it prints (api-docs, V3(Recommended)/EN/
// aster-finance-futures-api-v3.md L294-295).
const (
	venueSignerAddress  = "0x21cF8Ae13Bb72632562c6Fff438652Ba1a151bb0"
	venueSignerKey      = "0x4fd0a42218f3eae43a6ce26d22544e986139a01e5b34a62db53757ffca81bae1"
	venueDemoParam      = "symbol=ASTERUSDT&type=LIMIT&side=BUY&timeInForce=GTC&quantity=20&price=0.5"
	fixedNonce          = int64(1748310859508867)
	fixedNonceSignature = "d82a6784f5eff00b95ecb88145cf7a5fa6803ea6f67e0217262073da628750a742bb3ba555af418320e55029afe358957808d4f810d73ea663d9c91852cd6d941c"
)

const (
	domainTypeString  = "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
	messageTypeString = "Message(string msg)"
)

// Transcribed from the venue doc rather than read from the package constants, so
// a wrong constant in the signer fails here instead of moving both sides.
const (
	venueChainID           = 1666
	venueDomainName        = "AsterSignTransaction"
	venueDomainVersion     = "1"
	venueVerifyingContract = "0x0000000000000000000000000000000000000000"
)

func TestWalletSignerSignsVenueVector(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	if got := signer.Signer(); got != venueSignerAddress {
		t.Fatalf("Signer() = %s, want %s", got, venueSignerAddress)
	}

	signature, err := signer.(*walletSigner).signParam(venueDemoParam, fixedNonce)
	if err != nil {
		t.Fatalf("signParam: %v", err)
	}
	if len(signature) != 130 {
		t.Fatalf("signature has %d hex characters, want 130 (65 bytes)", len(signature))
	}
	if strings.HasPrefix(signature, "0x") || strings.HasPrefix(signature, "0X") {
		t.Fatalf("signature %q carries a 0x prefix, the venue wants bare hex", signature)
	}
	if lower := strings.ToLower(signature); lower != signature {
		t.Fatalf("signature %q is not lowercase hex", signature)
	}

	digest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signedParam(venueDemoParam, fixedNonce, venueSignerAddress)))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	if recovered := recoverSigner(t, digest, signature); recovered != venueSignerAddress {
		t.Fatalf("signature recovers to %s, want the API wallet %s", recovered, venueSignerAddress)
	}
	if signature != fixedNonceSignature {
		t.Fatalf("signature = %s, want the pinned vector %s", signature, fixedNonceSignature)
	}
}

func TestWalletSignerDigestComposition(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	nonce, signature, err := signer.Sign(venueDemoParam)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	signed := venueDemoParam + "&nonce=" + strconv.FormatInt(nonce, 10) + "&signer=" + signer.Signer()
	libraryDigest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signed))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	handDigest := crypto.Keccak256(bytes.Join([][]byte{
		{0x19, 0x01},
		eip712DomainSeparator(),
		crypto.Keccak256(bytes.Join([][]byte{
			crypto.Keccak256([]byte(messageTypeString)),
			crypto.Keccak256([]byte(signed)),
		}, nil)),
	}, nil))

	if !bytes.Equal(libraryDigest, handDigest) {
		t.Fatalf("typed-data digest %x, hand-composed EIP-712 digest %x", libraryDigest, handDigest)
	}
	if recovered := recoverSigner(t, handDigest, signature); recovered != venueSignerAddress {
		t.Fatalf("signature recovers to %s over the hand-composed digest, want %s", recovered, venueSignerAddress)
	}
}

func TestWalletSignerNonceTravelsWithSignature(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	before := time.Now().UnixMicro()
	nonce, signature, err := signer.Sign(venueDemoParam)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	after := time.Now().UnixMicro()

	if nonce < before || nonce > after {
		t.Fatalf("nonce %d is outside the call window [%d, %d]", nonce, before, after)
	}
	digest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signedParam(venueDemoParam, nonce, signer.Signer())))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	if recovered := recoverSigner(t, digest, signature); recovered != venueSignerAddress {
		t.Fatalf("signature over nonce=%d recovers to %s, want %s", nonce, recovered, venueSignerAddress)
	}
}

func TestWalletSignerNoncesAreUniqueAndStrictlyIncreasing(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	const goroutines, callsPerGoroutine = 100, 100
	nonces := make(chan int64, goroutines*callsPerGoroutine)

	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range callsPerGoroutine {
				nonce, signature, err := signer.Sign(venueDemoParam)
				if err != nil {
					t.Errorf("Sign: %v", err)
					return
				}
				if len(signature) != 130 {
					t.Errorf("signature has %d hex characters, want 130", len(signature))
					return
				}
				nonces <- nonce
			}
		}()
	}
	wg.Wait()
	close(nonces)

	collected := make([]int64, 0, goroutines*callsPerGoroutine)
	seen := make(map[int64]struct{}, goroutines*callsPerGoroutine)
	for nonce := range nonces {
		if _, duplicate := seen[nonce]; duplicate {
			t.Fatalf("nonce %d was handed out twice", nonce)
		}
		seen[nonce] = struct{}{}
		collected = append(collected, nonce)
	}
	if len(collected) != goroutines*callsPerGoroutine {
		t.Fatalf("collected %d nonces, want %d", len(collected), goroutines*callsPerGoroutine)
	}

	sort.Slice(collected, func(i, j int) bool { return collected[i] < collected[j] })
	for i := 1; i < len(collected); i++ {
		if collected[i] <= collected[i-1] {
			t.Fatalf("nonces are not strictly increasing at index %d: %d then %d", i, collected[i-1], collected[i])
		}
	}

	windowStart := time.Now().Add(-60 * time.Second).UnixMicro()
	windowEnd := time.Now().Add(60 * time.Second).UnixMicro()
	if collected[0] < windowStart || collected[len(collected)-1] > windowEnd {
		t.Fatalf("nonce range [%d, %d] leaves the venue's ±60 s window [%d, %d]",
			collected[0], collected[len(collected)-1], windowStart, windowEnd)
	}
}

func TestNewWalletSignerRejectsBadCredentials(t *testing.T) {
	cases := []struct {
		name    string
		address string
		key     string
	}{
		{name: "address too short", address: "0x21cF8Ae13Bb72632562c6Fff438652Ba1a151bb", key: venueSignerKey},
		{name: "address too long", address: venueSignerAddress + "0", key: venueSignerKey},
		{name: "address not hex", address: "0xzzcF8Ae13Bb72632562c6Fff438652Ba1a151bb0", key: venueSignerKey},
		{name: "address empty", address: "", key: venueSignerKey},
		{name: "key too short", address: venueSignerAddress, key: "0x4fd0a42218f3eae43a6ce26d22544e986139a01e5b34a62db53757ffca81ba"},
		{name: "key too long", address: venueSignerAddress, key: venueSignerKey + "e1"},
		{name: "key not hex", address: venueSignerAddress, key: "0xzzd0a42218f3eae43a6ce26d22544e986139a01e5b34a62db53757ffca81bae1"},
		{name: "address belongs to another key", address: "0x63DD5aCC6b1aa0f563956C0e534DD30B6dcF7C4e", key: venueSignerKey},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			signer, err := NewWalletSigner(tc.address, tc.key)
			if err == nil {
				t.Fatalf("NewWalletSigner(%q, %q) returned no error", tc.address, tc.key)
			}
			if signer != nil {
				t.Fatalf("NewWalletSigner returned a signer alongside the error: %v", signer)
			}
		})
	}
}

func TestSignedParamAppendsNonceAndSigner(t *testing.T) {
	got := signedParam(venueDemoParam, fixedNonce, venueSignerAddress)
	want := "symbol=ASTERUSDT&type=LIMIT&side=BUY&timeInForce=GTC&quantity=20&price=0.5" +
		"&nonce=1748310859508867&signer=0x21cF8Ae13Bb72632562c6Fff438652Ba1a151bb0"
	if got != want {
		t.Fatalf("signed parameter string = %q, want %q", got, want)
	}
}

func TestWalletSignerSignsParameterlessRequest(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	nonce, signature, err := signer.Sign("")
	if err != nil {
		t.Fatalf(`Sign(""): %v`, err)
	}

	signed := signedParam("", nonce, signer.Signer())
	want := "nonce=" + strconv.FormatInt(nonce, 10) + "&signer=" + venueSignerAddress
	if signed != want {
		t.Fatalf(`signed text = %q, want %q`, signed, want)
	}

	nonceField, _, found := strings.Cut(signed, "&")
	if !found {
		t.Fatalf("signed text %q carries no separator", signed)
	}
	textNonce, err := strconv.ParseInt(strings.TrimPrefix(nonceField, "nonce="), 10, 64)
	if err != nil {
		t.Fatalf("nonce field %q does not parse: %v", nonceField, err)
	}
	if textNonce != nonce {
		t.Fatalf("signed text carries nonce %d, Sign returned %d", textNonce, nonce)
	}

	digest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signed))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	if recovered := recoverSigner(t, digest, signature); recovered != venueSignerAddress {
		t.Fatalf("parameterless signature recovers to %s, want %s", recovered, venueSignerAddress)
	}
}

func TestSignedParamSkipsEmptyParts(t *testing.T) {
	nonceAndSigner := "&nonce=" + strconv.FormatInt(fixedNonce, 10) + "&signer=" + venueSignerAddress
	cases := []struct {
		name  string
		param string
		want  string
	}{
		{
			name:  "parameterless",
			param: "",
			want:  "nonce=" + strconv.FormatInt(fixedNonce, 10) + "&signer=" + venueSignerAddress,
		},
		{
			name:  "single symbol",
			param: "symbol=BTCUSDT",
			want:  "symbol=BTCUSDT" + nonceAndSigner,
		},
		{
			name:  "venue demo order",
			param: venueDemoParam,
			want:  venueDemoParam + nonceAndSigner,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := signedParam(tc.param, fixedNonce, venueSignerAddress); got != tc.want {
				t.Fatalf("signed parameter string = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestWalletSignerNeverRepeatsANonce(t *testing.T) {
	signer, err := NewWalletSigner(venueSignerAddress, venueSignerKey)
	if err != nil {
		t.Fatalf("NewWalletSigner: %v", err)
	}
	firstNonce, firstSignature, err := signer.Sign("")
	if err != nil {
		t.Fatalf(`first Sign(""): %v`, err)
	}
	secondNonce, secondSignature, err := signer.Sign("")
	if err != nil {
		t.Fatalf(`second Sign(""): %v`, err)
	}
	if secondNonce == firstNonce {
		t.Fatalf("second Sign reused nonce %d, which the venue answers with -1000 nonce used", firstNonce)
	}
	if secondSignature == firstSignature {
		t.Fatalf("second Sign reused signature %s", firstSignature)
	}

	digest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signedParam("", secondNonce, signer.Signer())))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	if recovered := recoverSigner(t, digest, secondSignature); recovered != venueSignerAddress {
		t.Fatalf("second signature recovers to %s over nonce=%d, want %s", recovered, secondNonce, venueSignerAddress)
	}
}

func TestNonceUsedResponseSurfacesAsAPIError(t *testing.T) {
	var requests atomic.Int32
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":-1000,"msg":"Nonce used"}`))
	})

	_, err := c.NewListenKey(context.Background())
	if err == nil {
		t.Fatal("NewListenKey returned no error for a -1000 nonce-used body")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %v is not an *APIError", err)
	}
	if apiErr.Code != -1000 {
		t.Fatalf("APIError.Code = %d, want -1000", apiErr.Code)
	}
	if apiErr.Msg != "Nonce used" {
		t.Fatalf("APIError.Msg = %q, want %q", apiErr.Msg, "Nonce used")
	}
	if apiErr.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("APIError.HTTPStatus = %d, want %d", apiErr.HTTPStatus, http.StatusBadRequest)
	}
	if IsUncertain(err) {
		t.Fatalf("-1000 reported as uncertain: %v", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("venue saw %d requests, want exactly 1: a -1000 must not be retried", got)
	}
}

func eip712DomainSeparator() []byte {
	chainID := make([]byte, 32)
	binary.BigEndian.PutUint64(chainID[24:], venueChainID)
	verifyingContract := make([]byte, 32)
	copy(verifyingContract[12:], common.HexToAddress(venueVerifyingContract).Bytes())
	return crypto.Keccak256(bytes.Join([][]byte{
		crypto.Keccak256([]byte(domainTypeString)),
		crypto.Keccak256([]byte(venueDomainName)),
		crypto.Keccak256([]byte(venueDomainVersion)),
		chainID,
		verifyingContract,
	}, nil))
}

func recoverSigner(t *testing.T, digest []byte, signatureHex string) string {
	t.Helper()
	raw, err := hex.DecodeString(signatureHex)
	if err != nil {
		t.Fatalf("signature %q is not hex: %v", signatureHex, err)
	}
	if len(raw) != 65 {
		t.Fatalf("signature decodes to %d bytes, want 65", len(raw))
	}
	if raw[64] != 27 && raw[64] != 28 {
		t.Fatalf("recovery byte is %d, want 27 or 28", raw[64])
	}
	raw[64] -= ethereumSignatureVOffset
	pub, err := crypto.SigToPub(digest, raw)
	if err != nil {
		t.Fatalf("SigToPub: %v", err)
	}
	return crypto.PubkeyToAddress(*pub).Hex()
}
