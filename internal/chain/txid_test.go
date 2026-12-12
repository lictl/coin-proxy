package chain

import (
	"encoding/base64"
	"testing"
)

func TestBitcoinTxID(t *testing.T) {
	// Genesis coinbase (legacy serialization).
	genesis := "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff4d04ffff001d0104455468652054696d65732030332f4a616e2f32303039204368616e63656c6c6f72206f6e206272696e6b206f66207365636f6e64206261696c6f757420666f722062616e6b73ffffffff0100f2052a01000000434104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac00000000"
	if id, err := BitcoinTxID(genesis); err != nil || id != "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b" {
		t.Fatalf("genesis txid = %s, %v", id, err)
	}
	// Segwit (P2WPKH) tx from regtest bitcoind; txid excludes witnesses.
	segwit := "02000000000101dc94b25658fa478ac89c070206c635a16422de9089bb5cd4156ee8e0620c356c0000000000fdffffff02fc051024010000001600142d15935009d10268651088fe3300b83e3df3bb5200e1f50500000000160014f7b7a21215d5c2a2a7246cb72efc86076d7a67b9024730440220359b50a53112d02a4a3cffd491aceec1db75400f268f48e8207b9ee2e0dc031202203d987c2ece02d126d0ee32fa3c9f857373f6392bbc4823f43d07ab8c725477ad012102bc752a214a4acdb4be96829f469128605fa3b5fc99d50eace9210efd9b6ec20165000000"
	if id, err := BitcoinTxID(segwit); err != nil || id != "65eed909d15254edd677298d5909fa5d7c22a86178dd3d27a1bbdc08968cd92e" {
		t.Fatalf("segwit txid = %s, %v", id, err)
	}
	if _, err := BitcoinTxID("0100"); err == nil {
		t.Fatal("truncated tx accepted")
	}
	if _, err := BitcoinTxID("01000000000102ff"); err == nil {
		t.Fatal("truncated segwit tx accepted")
	}
}

func TestEVMTxHash(t *testing.T) {
	// keccak256 of the single byte 0x00.
	if h, _ := EVMTxHash("0x00"); h != "0xbc36789e7a1e281436464229828f817d6612f7b477d66591ff96a9e064bcc98a" {
		t.Fatalf("hash = %s", h)
	}
}

func TestSolanaSignature(t *testing.T) {
	tx := append([]byte{1}, make([]byte, 64)...)
	tx[1] = 7
	sig, err := SolanaSignature(base64.StdEncoding.EncodeToString(tx), "base64")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := base58Decode(sig)
	if len(b) != 64 || b[0] != 7 {
		t.Fatalf("round trip failed: %s (%d bytes)", sig, len(b))
	}
	sig2, err := SolanaSignature(base58Encode(tx), "base58")
	if err != nil || sig2 != sig {
		t.Fatalf("base58 input: %s %v", sig2, err)
	}
}
