"""Dual-dimension TPM + RPM token-bucket rate limiter with atomic pre-flight and reconciliation."""
import time
from dataclasses import dataclass
from typing import Dict, Optional


class RateLimitError(ValueError):
    """Raised on invalid tier limits, unknown tenant/reservation, or negative token counts."""


@dataclass(frozen=True)
class RateLimitTier:
    """Per-minute RPM and TPM limits with optional burst capacity multiplier."""
    rpm_limit: int
    tpm_limit: int
    window_seconds: float = 60.0
    burst_multiplier: float = 1.0

    def __post_init__(self) -> None:
        if self.rpm_limit <= 0 or self.tpm_limit <= 0:
            raise RateLimitError("rpm_limit and tpm_limit must be positive")
        if self.window_seconds <= 0 or self.burst_multiplier < 1.0:
            raise RateLimitError("Require window_seconds > 0 and burst_multiplier >= 1.0")

    @property
    def rpm_capacity(self) -> float:
        return self.rpm_limit * self.burst_multiplier

    @property
    def tpm_capacity(self) -> float:
        return self.tpm_limit * self.burst_multiplier


@dataclass(frozen=True)
class AcquireResult:
    """Decision returned by atomic pre-flight acquisition."""
    allowed: bool
    tenant_id: str
    reservation_id: Optional[str]
    limiting_dimension: Optional[str]
    retry_after_s: float
    rpm_remaining: float
    tpm_remaining: float


@dataclass(frozen=True)
class ReconcileResult:
    """Outcome of reconciling actual completion tokens against estimated reservation."""
    reservation_id: str
    estimated_tokens: int
    actual_tokens: int
    delta_tokens: int  # positive = refunded, negative = overrun debited
    tpm_remaining: float


@dataclass
class _TenantBucketState:
    tier: RateLimitTier
    rpm_tokens: float
    tpm_tokens: float
    last_refill_ts: float


@dataclass
class _Reservation:
    tenant_id: str
    estimated_tokens: int


class DualDimensionLimiter:
    """Enforces atomic RPM + TPM token buckets with post-completion reconciliation."""

    def __init__(self) -> None:
        self._tenants: Dict[str, _TenantBucketState] = {}
        self._reservations: Dict[str, _Reservation] = {}
        self._seq = 0

    def register_tenant(self, tenant_id: str, tier: RateLimitTier, now: Optional[float] = None) -> None:
        """Register or update a tenant's rate limit tier."""
        if not tenant_id:
            raise RateLimitError("tenant_id must be non-empty")
        ts = time.monotonic() if now is None else now
        self._tenants[tenant_id] = _TenantBucketState(
            tier=tier,
            rpm_tokens=tier.rpm_capacity,
            tpm_tokens=tier.tpm_capacity,
            last_refill_ts=ts,
        )

    def _refill(self, state: _TenantBucketState, ts: float) -> None:
        if ts < state.last_refill_ts:
            raise RateLimitError("Timestamp cannot move backwards")
        elapsed = ts - state.last_refill_ts
        if elapsed > 0:
            rpm_rate = state.tier.rpm_limit / state.tier.window_seconds
            tpm_rate = state.tier.tpm_limit / state.tier.window_seconds
            state.rpm_tokens = min(state.tier.rpm_capacity, state.rpm_tokens + elapsed * rpm_rate)
            state.tpm_tokens = min(state.tier.tpm_capacity, state.tpm_tokens + elapsed * tpm_rate)
            state.last_refill_ts = ts

    def acquire(
        self,
        tenant_id: str,
        estimated_tokens: int,
        now: Optional[float] = None,
    ) -> AcquireResult:
        """Atomically check and reserve 1 RPM and estimated_tokens TPM."""
        if estimated_tokens <= 0:
            raise RateLimitError("estimated_tokens must be positive")
        state = self._tenants.get(tenant_id)
        if state is None:
            raise RateLimitError(f"Unregistered tenant: {tenant_id!r}")
        if estimated_tokens > state.tier.tpm_capacity:
            raise RateLimitError(
                f"estimated_tokens ({estimated_tokens}) exceeds max TPM burst capacity ({state.tier.tpm_capacity})"
            )

        ts = time.monotonic() if now is None else now
        self._refill(state, ts)

        rpm_wait = 0.0
        if state.rpm_tokens < 1.0:
            rpm_rate = state.tier.rpm_limit / state.tier.window_seconds
            rpm_wait = (1.0 - state.rpm_tokens) / rpm_rate

        tpm_wait = 0.0
        if state.tpm_tokens < estimated_tokens:
            tpm_rate = state.tier.tpm_limit / state.tier.window_seconds
            tpm_wait = (estimated_tokens - state.tpm_tokens) / tpm_rate

        if rpm_wait > 0.0 or tpm_wait > 0.0:
            dim = "tpm" if tpm_wait >= rpm_wait else "rpm"
            return AcquireResult(
                allowed=False,
                tenant_id=tenant_id,
                reservation_id=None,
                limiting_dimension=dim,
                retry_after_s=round(max(rpm_wait, tpm_wait), 4),
                rpm_remaining=round(max(0.0, state.rpm_tokens), 4),
                tpm_remaining=round(max(0.0, state.tpm_tokens), 4),
            )

        # Atomic deduct across both dimensions
        state.rpm_tokens -= 1.0
        state.tpm_tokens -= float(estimated_tokens)
        self._seq += 1
        res_id = f"{tenant_id}-{self._seq}"
        self._reservations[res_id] = _Reservation(tenant_id=tenant_id, estimated_tokens=estimated_tokens)

        return AcquireResult(
            allowed=True,
            tenant_id=tenant_id,
            reservation_id=res_id,
            limiting_dimension=None,
            retry_after_s=0.0,
            rpm_remaining=round(state.rpm_tokens, 4),
            tpm_remaining=round(state.tpm_tokens, 4),
        )

    def reconcile(
        self,
        reservation_id: str,
        actual_tokens: int,
        now: Optional[float] = None,
    ) -> ReconcileResult:
        """Refund unused tokens or debit overrun once actual LLM usage is known."""
        if actual_tokens < 0:
            raise RateLimitError("actual_tokens cannot be negative")
        res = self._reservations.pop(reservation_id, None)
        if res is None:
            raise RateLimitError(f"Unknown or already reconciled reservation_id: {reservation_id!r}")
        state = self._tenants[res.tenant_id]
        ts = time.monotonic() if now is None else now
        self._refill(state, ts)

        delta = res.estimated_tokens - actual_tokens
        state.tpm_tokens = min(state.tier.tpm_capacity, state.tpm_tokens + delta)
        return ReconcileResult(
            reservation_id=reservation_id,
            estimated_tokens=res.estimated_tokens,
            actual_tokens=actual_tokens,
            delta_tokens=delta,
            tpm_remaining=round(state.tpm_tokens, 4),
        )
