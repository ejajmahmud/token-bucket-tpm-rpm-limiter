import io
import json
import unittest
from contextlib import redirect_stdout
from token_bucket_tpm_rpm_limiter import (
    DualDimensionLimiter,
    RateLimitError,
    RateLimitTier,
)
from token_bucket_tpm_rpm_limiter.cli import main as cli_main


class TestTokenBucketTpmRpmLimiter(unittest.TestCase):
    def test_atomic_rollback_does_not_leak_rpm_on_tpm_rejection(self):
        limiter = DualDimensionLimiter()
        limiter.register_tenant("t1", RateLimitTier(rpm_limit=5, tpm_limit=1000), now=0.0)
        ok = limiter.acquire("t1", estimated_tokens=800, now=0.0)
        self.assertTrue(ok.allowed)
        blocked = limiter.acquire("t1", estimated_tokens=500, now=0.0)
        self.assertFalse(blocked.allowed)
        self.assertEqual(blocked.limiting_dimension, "tpm")
        # RPM should still have 4.0 remaining, not 3.0
        self.assertEqual(blocked.rpm_remaining, 4.0)

    def test_reconcile_refunds_unused_and_debits_overrun(self):
        limiter = DualDimensionLimiter()
        limiter.register_tenant("t1", RateLimitTier(rpm_limit=10, tpm_limit=1000), now=0.0)
        a1 = limiter.acquire("t1", estimated_tokens=700, now=0.0)
        rec1 = limiter.reconcile(a1.reservation_id, actual_tokens=200, now=0.0)
        self.assertEqual(rec1.delta_tokens, 500)
        self.assertEqual(rec1.tpm_remaining, 800.0)

        a2 = limiter.acquire("t1", estimated_tokens=600, now=0.0)
        rec2 = limiter.reconcile(a2.reservation_id, actual_tokens=900, now=0.0)
        self.assertEqual(rec2.delta_tokens, -300)
        self.assertEqual(rec2.tpm_remaining, -100.0)

    def test_continuous_refill_over_time(self):
        limiter = DualDimensionLimiter()
        limiter.register_tenant("t1", RateLimitTier(rpm_limit=60, tpm_limit=6000), now=0.0)
        limiter.acquire("t1", estimated_tokens=6000, now=0.0)
        blocked = limiter.acquire("t1", estimated_tokens=500, now=0.0)
        self.assertFalse(blocked.allowed)
        self.assertAlmostEqual(blocked.retry_after_s, 5.0)
        allowed = limiter.acquire("t1", estimated_tokens=500, now=5.0)
        self.assertTrue(allowed.allowed)

    def test_error_handling_for_invalid_inputs(self):
        limiter = DualDimensionLimiter()
        with self.assertRaises(RateLimitError):
            RateLimitTier(rpm_limit=0, tpm_limit=100)
        with self.assertRaises(RateLimitError):
            limiter.acquire("missing", 100)
        limiter.register_tenant("t1", RateLimitTier(rpm_limit=5, tpm_limit=100), now=0.0)
        with self.assertRaises(RateLimitError):
            limiter.acquire("t1", 200, now=0.0)
        with self.assertRaises(RateLimitError):
            limiter.reconcile("nonexistent", 10)

    def test_cli_main_refunds_and_allows_next_request(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--rpm", "10", "--tpm", "2000", "--est", "1200", "--actual", "400"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["acquire_1"]["allowed"])
        self.assertFalse(data["acquire_2_before_reconcile"]["allowed"])
        self.assertTrue(data["acquire_3_after_refund"]["allowed"])


if __name__ == "__main__":
    unittest.main()
