"""Task-independent, evaluator-only rollout seed scheduling.

Attempt indices in archives are one-based. The first attempt always uses the
base seed; increment mode adds the zero-based offset. No wraparound or retries.
"""
MIN_SEED = -(2**63)
MAX_SEED = 2**63 - 1


def resolve_rollout_seeds(seed=0, *, seed_mode='fixed', max_attempts=1):
    """Validate the complete schedule before any model, workspace or reset I/O."""
    if type(seed) is not int or not MIN_SEED <= seed <= MAX_SEED:
        raise ValueError('seed must be a signed 64-bit integer (not boolean or float)')
    if type(seed_mode) is not str or seed_mode not in ('fixed', 'increment'):
        raise ValueError('seed_mode must be fixed or increment')
    if type(max_attempts) is not int or not 1 <= max_attempts <= 1000:
        raise ValueError('max_attempts must be 1..1000')
    if seed_mode == 'increment' and seed + max_attempts - 1 > MAX_SEED:
        raise ValueError('increment seed schedule exceeds signed 64-bit range')
    return tuple(seed + (offset if seed_mode == 'increment' else 0)
                 for offset in range(max_attempts))
