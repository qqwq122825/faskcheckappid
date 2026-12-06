#!/usr/bin/env python3
import argparse
import hashlib
import json
import statistics
import sys
import time

import gmpy2

N_HEX = (
    "AC6BDB41324A9A9BF166DE5E1389582FAF72B6651987EE07FC3192943DB56050A37329CBB4"
    "A099ED8193E0757767A13DD52312AB4B03310DCD7F48A9DA04FD50E8083969EDB767B0CF"
    "6095179A163AB3661A05FBD5FAAAE82918A9962F0B93B855F97993EC975EEAA80D740ADB"
    "F4FF747359D041D5C33EA71D281E446B14773BCA97B43A23FB801676BD207A436C6481F1"
    "D2B9078717461A5B9D32E688F87748544523B524B0D57D5EA77A2775D2ECFA032CFBDBF5"
    "2FB3786160279004E57AE6AF874E7303CE53299CCC041C7BC308D82A5698F3A8D0C38271"
    "AE35F8E9DBFBB694B5C803D89F7AE435DE236D525F54759B65E372FCD68EF20FA7111F9E"
    "4AFF73"
)


def derive(label: str, size: int) -> bytes:
    output = bytearray()
    counter = 0
    while len(output) < size:
        output.extend(hashlib.sha256(f"{label}:{counter}".encode()).digest())
        counter += 1
    return bytes(output[:size])


def inputs(as_mpz: bool):
    values = (
        int(N_HEX, 16),
        int.from_bytes(derive("base", 256), "big") % int(N_HEX, 16),
        int.from_bytes(derive("a", 32), "big"),
        int.from_bytes(derive("x", 32), "big"),
        int.from_bytes(derive("e", 64), "big"),
    )
    return tuple(gmpy2.mpz(value) for value in values) if as_mpz else values


def one_run(rounds: int, mode: str):
    n, base, a, x, e = inputs(mode == "kernel")
    mask = (1 << 64) - 1
    checksum = 0
    started = time.perf_counter()
    for _ in range(rounds):
        if mode == "kernel":
            r1 = gmpy2.powmod(2, a, n)
            r2 = gmpy2.powmod(2, x, n)
            r3 = gmpy2.powmod(base, e, n)
        else:
            # Mirrors fastcheck.protocols.srp_auth.mod_pow: Python ints enter,
            # GMP computes, and the result is converted back to Python int.
            r1 = int(gmpy2.powmod(2, a, n))
            r2 = int(gmpy2.powmod(2, x, n))
            r3 = int(gmpy2.powmod(base, e, n))
        checksum = (checksum + (int(r1) & mask)) & mask
        checksum = (checksum + (int(r2) & mask)) & mask
        checksum = (checksum + (int(r3) & mask)) & mask
    elapsed = time.perf_counter() - started
    return elapsed, checksum


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=2000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--mode", choices=("kernel", "current"), default="current")
    parser.add_argument("--label", default="python")
    args = parser.parse_args()
    samples = [one_run(args.rounds, args.mode) for _ in range(args.repeats)]
    times = [sample[0] for sample in samples]
    checksums = {sample[1] for sample in samples}
    if len(checksums) != 1:
        raise SystemExit("checksum mismatch between repeats")
    elapsed = statistics.median(times)
    print(json.dumps({
        "engine": f"{args.label}-gmpy2-{args.mode}",
        "runtime": f"Python {sys.version.split()[0]} / gmpy2 {gmpy2.version()} / {gmpy2.mp_version()}",
        "rounds": args.rounds,
        "operations": args.rounds * 3,
        "repeats": args.repeats,
        "median_seconds": elapsed,
        "srp_math_sets_per_second": args.rounds / elapsed,
        "powmods_per_second": args.rounds * 3 / elapsed,
        "checksum": next(iter(checksums)),
        "samples_seconds": times,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
