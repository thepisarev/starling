from starling.bot import attachment_idle_backoff


def test_idle_backoff_grows_then_caps_without_overflow() -> None:
    # 2.0 ** (idle - 4) overflowed after ~1000 empty passes
    # (about 8.5 h at the 30 s pause), then failed every ~2 s.
    assert [attachment_idle_backoff(n) for n in (1, 3, 4, 5, 9)] == [0.0, 0.0, 1.0, 2.0, 30.0]
    assert attachment_idle_backoff(1100) == 30.0
    assert attachment_idle_backoff(10 ** 9) == 30.0
