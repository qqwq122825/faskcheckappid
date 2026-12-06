package main

/*
#cgo darwin CFLAGS: -I/opt/homebrew/include
#cgo darwin LDFLAGS: -L/opt/homebrew/lib -lgmp
#include <gmp.h>
#include <stdint.h>
#include <stdlib.h>

static uint64_t run_gmp(const unsigned char *n_buf, size_t n_len,
                        const unsigned char *base_buf, size_t base_len,
                        const unsigned char *a_buf, size_t a_len,
                        const unsigned char *x_buf, size_t x_len,
                        const unsigned char *e_buf, size_t e_len,
                        int rounds) {
    mpz_t n, base, a, x, e, r;
    mpz_inits(n, base, a, x, e, r, NULL);
    mpz_import(n, n_len, 1, 1, 1, 0, n_buf);
    mpz_import(base, base_len, 1, 1, 1, 0, base_buf);
    mpz_import(a, a_len, 1, 1, 1, 0, a_buf);
    mpz_import(x, x_len, 1, 1, 1, 0, x_buf);
    mpz_import(e, e_len, 1, 1, 1, 0, e_buf);
    uint64_t checksum = 0;
    for (int i = 0; i < rounds; i++) {
        mpz_set_ui(r, 2); mpz_powm(r, r, a, n); checksum += mpz_get_ui(r);
        mpz_set_ui(r, 2); mpz_powm(r, r, x, n); checksum += mpz_get_ui(r);
        mpz_powm(r, base, e, n); checksum += mpz_get_ui(r);
    }
    mpz_clears(n, base, a, x, e, r, NULL);
    return checksum;
}
*/
import "C"

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"runtime"
	"sort"
	"time"
	"unsafe"
)

const nHex = "AC6BDB41324A9A9BF166DE5E1389582FAF72B6651987EE07FC3192943DB56050A37329CBB4" +
	"A099ED8193E0757767A13DD52312AB4B03310DCD7F48A9DA04FD50E8083969EDB767B0CF" +
	"6095179A163AB3661A05FBD5FAAAE82918A9962F0B93B855F97993EC975EEAA80D740ADB" +
	"F4FF747359D041D5C33EA71D281E446B14773BCA97B43A23FB801676BD207A436C6481F1" +
	"D2B9078717461A5B9D32E688F87748544523B524B0D57D5EA77A2775D2ECFA032CFBDBF5" +
	"2FB3786160279004E57AE6AF874E7303CE53299CCC041C7BC308D82A5698F3A8D0C38271" +
	"AE35F8E9DBFBB694B5C803D89F7AE435DE236D525F54759B65E372FCD68EF20FA7111F9E" +
	"4AFF73"

func derive(label string, size int) []byte {
	out := make([]byte, 0, size)
	for counter := 0; len(out) < size; counter++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", label, counter)))
		out = append(out, sum[:]...)
	}
	return out[:size]
}

type benchInputs struct { n, base, a, x, e []byte }

func makeInputs() benchInputs {
	nBytes, _ := hex.DecodeString(nHex)
	n := new(big.Int).SetBytes(nBytes)
	base := new(big.Int).Mod(new(big.Int).SetBytes(derive("base", 256)), n).Bytes()
	return benchInputs{nBytes, base, derive("a", 32), derive("x", 32), derive("e", 64)}
}

func runMathBig(rounds int, in benchInputs) (time.Duration, uint64) {
	n := new(big.Int).SetBytes(in.n)
	base := new(big.Int).SetBytes(in.base)
	a := new(big.Int).SetBytes(in.a)
	x := new(big.Int).SetBytes(in.x)
	e := new(big.Int).SetBytes(in.e)
	two := big.NewInt(2)
	r := new(big.Int)
	var checksum uint64
	started := time.Now()
	for i := 0; i < rounds; i++ {
		r.Exp(two, a, n); checksum += r.Uint64()
		r.Exp(two, x, n); checksum += r.Uint64()
		r.Exp(base, e, n); checksum += r.Uint64()
	}
	return time.Since(started), checksum
}

func bytePtr(v []byte) *C.uchar { return (*C.uchar)(unsafe.Pointer(&v[0])) }

func runGMP(rounds int, in benchInputs) (time.Duration, uint64) {
	started := time.Now()
	checksum := C.run_gmp(
		bytePtr(in.n), C.size_t(len(in.n)), bytePtr(in.base), C.size_t(len(in.base)),
		bytePtr(in.a), C.size_t(len(in.a)), bytePtr(in.x), C.size_t(len(in.x)),
		bytePtr(in.e), C.size_t(len(in.e)), C.int(rounds))
	return time.Since(started), uint64(checksum)
}

func main() {
	engine := flag.String("engine", "mathbig", "mathbig or gmp")
	rounds := flag.Int("rounds", 2000, "SRP math sets")
	repeats := flag.Int("repeats", 5, "repeats")
	flag.Parse()
	in := makeInputs()
	times := make([]float64, 0, *repeats)
	checksums := map[uint64]bool{}
	for i := 0; i < *repeats; i++ {
		var elapsed time.Duration
		var checksum uint64
		if *engine == "gmp" { elapsed, checksum = runGMP(*rounds, in) } else { elapsed, checksum = runMathBig(*rounds, in) }
		times = append(times, elapsed.Seconds())
		checksums[checksum] = true
	}
	if len(checksums) != 1 { panic("checksum mismatch between repeats") }
	sorted := append([]float64(nil), times...); sort.Float64s(sorted)
	median := sorted[len(sorted)/2]
	var checksum uint64; for value := range checksums { checksum = value }
	result := map[string]any{
		"engine": "go-" + *engine, "runtime": runtime.Version(),
		"rounds": *rounds, "operations": *rounds * 3, "repeats": *repeats,
		"median_seconds": median, "srp_math_sets_per_second": float64(*rounds)/median,
		"powmods_per_second": float64(*rounds*3)/median,
		"checksum": checksum, "samples_seconds": times,
	}
	encoded, _ := json.Marshal(result); fmt.Println(string(encoded))
}
