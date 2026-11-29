"""CLI for Token Bucket TPM/RPM Limiter."""
import argparse
import json
from dataclasses import asdict
from typing import List, Optional
from .core import DualDimensionLimiter, RateLimitTier


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Simulate dual-dimension TPM/RPM token bucket limiting")
    parser.add_argument("--rpm", type=int, default=10, help="RPM limit")
    parser.add_argument("--tpm", type=int, default=2000, help="TPM limit")
    parser.add_argument("--est", type=int, default=1200, help="Estimated tokens per request")
    parser.add_argument("--actual", type=int, default=400, help="Actual completion tokens")
    args = parser.parse_args(argv)

    limiter = DualDimensionLimiter()
    limiter.register_tenant("demo", RateLimitTier(rpm_limit=args.rpm, tpm_limit=args.tpm), now=0.0)
    r1 = limiter.acquire("demo", estimated_tokens=args.est, now=0.0)
    r2_blocked = limiter.acquire("demo", estimated_tokens=args.est, now=0.0)
    rec = limiter.reconcile(r1.reservation_id, actual_tokens=args.actual, now=0.1) if r1.reservation_id else None
    r3_after_refund = limiter.acquire("demo", estimated_tokens=args.est, now=0.1)

    print(json.dumps({
        "acquire_1": asdict(r1),
        "acquire_2_before_reconcile": asdict(r2_blocked),
        "reconcile_1": asdict(rec) if rec else None,
        "acquire_3_after_refund": asdict(r3_after_refund),
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
