package chain

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/big"
	"strings"

	"golang.org/x/crypto/sha3"
)

var errShortTx = errors.New("truncated transaction")

// BitcoinTxID returns the txid (big-endian hex) of a raw transaction,
// stripping segwit marker, flag and witnesses before hashing.
func BitcoinTxID(rawHex string) (string, error) {
	b, err := hex.DecodeString(strings.TrimSpace(rawHex))
	if err != nil {
		return "", err
	}
	stripped, err := stripWitness(b)
	if err != nil {
		return "", err
	}
	h1 := sha256.Sum256(stripped)
	h2 := sha256.Sum256(h1[:])
	for i, j := 0, len(h2)-1; i < j; i, j = i+1, j-1 {
		h2[i], h2[j] = h2[j], h2[i]
	}
	return hex.EncodeToString(h2[:]), nil
}

type reader struct {
	b   []byte
	off int
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || r.off+n > len(r.b) {
		r.err = errShortTx
		return nil
	}
	s := r.b[r.off : r.off+n]
	r.off += n
	return s
}

func (r *reader) varint() int {
	p := r.take(1)
	if p == nil {
		return 0
	}
	var v uint64
	switch p[0] {
	case 0xfd:
		if s := r.take(2); s != nil {
			v = uint64(binary.LittleEndian.Uint16(s))
		}
	case 0xfe:
		if s := r.take(4); s != nil {
			v = uint64(binary.LittleEndian.Uint32(s))
		}
	case 0xff:
		if s := r.take(8); s != nil {
			v = binary.LittleEndian.Uint64(s)
		}
	default:
		v = uint64(p[0])
	}
	if v > uint64(len(r.b)) { // cannot be longer than the whole tx
		r.err = errShortTx
		return 0
	}
	return int(v)
}

func stripWitness(b []byte) ([]byte, error) {
	if len(b) < 10 {
		return nil, errShortTx
	}
	if b[4] != 0x00 || b[5] != 0x01 {
		return b, nil // legacy serialization: hash as-is
	}
	r := &reader{b: b}
	version := r.take(4)
	r.take(2) // marker, flag
	start := r.off
	nIn := r.varint()
	for range nIn {
		r.take(36)
		r.take(r.varint())
		r.take(4)
	}
	nOut := r.varint()
	for range nOut {
		r.take(8)
		r.take(r.varint())
	}
	end := r.off
	for range nIn {
		items := r.varint()
		for range items {
			r.take(r.varint())
		}
	}
	lock := r.take(4)
	if r.err != nil {
		return nil, r.err
	}
	if r.off != len(b) {
		return nil, errors.New("trailing bytes after transaction")
	}
	out := make([]byte, 0, 4+(end-start)+4)
	out = append(out, version...)
	out = append(out, b[start:end]...)
	return append(out, lock...), nil
}

// EVMTxHash returns keccak256 of a raw signed transaction.
func EVMTxHash(rawHex string) (string, error) {
	b, err := hex.DecodeString(strings.TrimPrefix(strings.TrimSpace(rawHex), "0x"))
	if err != nil {
		return "", err
	}
	if len(b) == 0 {
		return "", errShortTx
	}
	h := sha3.NewLegacyKeccak256()
	h.Write(b)
	return "0x" + hex.EncodeToString(h.Sum(nil)), nil
}

// SolanaSignature returns the first signature (the transaction id) of a
// wire-format transaction encoded as base64 or base58.
func SolanaSignature(tx, encoding string) (string, error) {
	var b []byte
	var err error
	if encoding == "base58" {
		b, err = base58Decode(tx)
	} else {
		b, err = base64.StdEncoding.DecodeString(strings.TrimSpace(tx))
	}
	if err != nil {
		return "", err
	}
	r := &reader{b: b}
	// compact-u16 signature count
	n, shift := 0, 0
	for {
		p := r.take(1)
		if p == nil {
			return "", errShortTx
		}
		n |= int(p[0]&0x7f) << shift
		if p[0]&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 14 {
			return "", errors.New("bad signature count")
		}
	}
	if n == 0 {
		return "", errors.New("transaction has no signatures")
	}
	sig := r.take(64)
	if r.err != nil {
		return "", r.err
	}
	return base58Encode(sig), nil
}

const b58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

func base58Encode(b []byte) string {
	x := new(big.Int).SetBytes(b)
	base, mod := big.NewInt(58), new(big.Int)
	var out []byte
	for x.Sign() > 0 {
		x.DivMod(x, base, mod)
		out = append(out, b58[mod.Int64()])
	}
	for _, c := range b {
		if c != 0 {
			break
		}
		out = append(out, '1')
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return string(out)
}

func base58Decode(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	x := new(big.Int)
	for _, c := range s {
		i := strings.IndexRune(b58, c)
		if i < 0 {
			return nil, errors.New("invalid base58")
		}
		x.Mul(x, big.NewInt(58))
		x.Add(x, big.NewInt(int64(i)))
	}
	out := x.Bytes()
	for _, c := range s {
		if c != '1' {
			break
		}
		out = append([]byte{0}, out...)
	}
	return out, nil
}
