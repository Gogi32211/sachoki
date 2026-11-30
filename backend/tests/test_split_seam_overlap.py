"""2026-11-30: the nightly split self-heal never fired. Real cases from that night (stored = app DB, fetched = Massive adjusted)."""
from studio.split_rebase import seam_from_overlap, snap_factor

D = ["2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"]


def _f(closes, dates=D):
    return [{"date": d, "close": c} for d, c in zip(dates, closes)]


def test_sndk_seam_already_in_store():          # 8:1 forward split on 11-20, stored before the self-heal existed
    st = dict(zip(D, [937.46, 885.01, 809.11, 797.24, 776.22, 755.16, 79.24, 87.71, 77.95, 73.61, 85.36]))
    fe = _f([117.1825, 110.6263, 101.1388, 99.655, 97.0275, 94.395, 79.24, 87.71, 77.95, 73.61, 85.36])
    f, seam = seam_from_overlap(st, fe)
    assert snap_factor(f) == 8.0 and seam == "2026-11-20"


def test_sgly_reverse_split_cent_rounded():      # 1:10 reverse split; stored sub-$1 prices are rounded to the cent
    dd = D[:10]
    st = dict(zip(dd, [0.63, 0.68, 0.55, 0.5, 0.42, 0.41, 0.39, 0.37, 0.35, 0.35]))
    fe = _f([6.3, 6.803, 5.49, 4.998, 4.159, 4.083, 3.854, 3.747, 3.502, 3.47], dd)
    f, seam = seam_from_overlap(st, fe)
    assert snap_factor(f) == 0.1 and seam is None          # whole overlap on the old basis → caller uses the first new bar


def test_sprc_reverse_split():
    dd = D[:10]
    st = dict(zip(dd, [0.36, 0.35, 0.33, 0.33, 0.27, 0.3, 0.2, 0.19, 0.18, 0.2]))
    fe = _f([1.7765, 1.7655, 1.6535, 1.6485, 1.3505, 1.5, 0.9775, 0.951, 0.8925, 1.004], dd)
    f, seam = seam_from_overlap(st, fe)
    assert snap_factor(f) == 0.2


def test_real_crash_is_not_a_split():            # a −70 % news gap: the vendor agrees with the store → nothing to heal
    st = dict(zip(D, [10, 10.2, 9.9, 10.1, 3.1, 3.0, 2.9, 3.2, 3.0, 2.8, 2.9]))
    assert seam_from_overlap(st, _f(list(st.values()))) is None


def test_inconsistent_ratios_rejected():         # no single factor explains the old block → never rebase on a guess
    st = dict(zip(D[:6], [100, 100, 100, 100, 100, 100]))
    fe = _f([50, 33, 25, 50, 20, 50], D[:6])
    assert seam_from_overlap(st, fe) is None


def test_small_ratio_ignored():                  # < 20 % basis step (e.g. a dividend-sized drift) is never auto-rebased
    st = dict(zip(D[:5], [110, 110, 110, 110, 110]))
    assert seam_from_overlap(st, _f([100] * 5, D[:5])) is None
