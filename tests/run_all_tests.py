#!/usr/bin/env python3
import sys
import os
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from tests import test_durability
from tests import test_epoch_fencing
from tests import test_rebalance
from tests import benchmark

def main():
    print("=====================================================================")
    print("      KAFKA-LITE DISTRIBUTED EVENT LOG: VERIFICATION TEST SUITE      ")
    print("=====================================================================")

    t0 = time.time()
    results = {}

    try:
        test_durability.run()
        results["Durability & Zero Loss on Failover"] = "PASS"
    except Exception as e:
        print(f"\n[FAIL] Durability test failed: {e}")
        results["Durability & Zero Loss on Failover"] = f"FAIL ({e})"

    try:
        test_epoch_fencing.run()
        results["Single Ownership & Epoch Fencing"] = "PASS"
    except Exception as e:
        print(f"\n[FAIL] Epoch fencing test failed: {e}")
        results["Single Ownership & Epoch Fencing"] = f"FAIL ({e})"

    try:
        test_rebalance.run()
        results["Consumer Rebalancing & Offset Resumption"] = "PASS"
    except Exception as e:
        print(f"\n[FAIL] Consumer rebalance test failed: {e}")
        results["Consumer Rebalancing & Offset Resumption"] = f"FAIL ({e})"

    try:
        benchmark.run()
        results["Throughput & Recovery Benchmarking"] = "PASS"
    except Exception as e:
        print(f"\n[FAIL] Benchmark test failed: {e}")
        results["Throughput & Recovery Benchmarking"] = f"FAIL ({e})"

    elapsed = time.time() - t0

    print("\n" + "="*65)
    print("                 FINAL VERIFICATION SUMMARY MATRIX                 ")
    print("="*65)
    for test_name, status in results.items():
        symbol = "✓" if status == "PASS" else "✗"
        print(f" {symbol} {test_name:<45} : {status}")
    print("="*65)
    print(f" Total Test Duration: {elapsed:.2f} seconds\n")

if __name__ == "__main__":
    main()
