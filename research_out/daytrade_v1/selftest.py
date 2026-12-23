import numpy as np, sim
mi = np.arange(570, 960); n = 390; o = np.full(n, 100.); h = o + .1; l = o - .1; c = o.copy(); v = np.ones(n); vw = o.copy()
h2 = h.copy(); h2[50] = 101; assert sim.orb_signal(mi, h2, 100.5) == 51 and sim.orb_signal(mi, h, 100.5) is None
h3 = h.copy(); h3[2] = 200; assert sim.orb_signal(mi, h3, 100.5) is None                      # before 09:35 is not a signal
g = sim.run_long(mi, o, l, c, 51, 99.); assert not g[2] and abs(g[0] - (100 * .9995 / (100 * 1.0005) - 1)) < 1e-12
l2 = l.copy(); l2[60] = 98; g = sim.run_long(mi, o, l2, c, 51, 99.); assert g[2] and abs(g[1] + .01) < 1e-12
o2 = o.copy(); o2[60] = 97; g = sim.run_long(mi, o2, l2, c, 51, 99.); assert abs(g[1] + .03) < 1e-12        # gap through the stop fills at the open
l3 = l.copy(); l3[51] = 98; assert sim.run_long(mi, o, l3, c, 51, 99.)[2]                       # entry bar counts
c4 = 100 + np.arange(n) * .01; l4 = c4 - .001; vw4 = c4.copy(); F = sim.five(mi, c4, l4, c4, v, vw4); assert sim.first_hour_ok(F) and sim.vwap_signal(F, n) is None
l5 = l4.copy(); l5[72] = 90; F = sim.five(mi, c4, l5, c4, v, vw4); assert sim.vwap_signal(F, n) == (75, 90.)
c6 = c4.copy(); c6[74] = 90; F = sim.five(mi, c4, l5, c6, v, vw4); assert sim.vwap_signal(F, n) is None  # closed below: no trade
O = np.full((20, 390), 100.); C = O.copy(); W = O.copy()
C[:14, :] = 100.5; C[:14, -1] = 100; O[15, 60:] = 102; C[15, 59:] = 102; W[15] = 101
P = sim.band_paths(O, C, W, np.zeros(20, bool)); assert P[15] == [(1, 60, 390)], P[15]; assert abs(sim.path_ret(P[15], O, C, 15) + .0002) < 1e-9
O[16, 0:] = 100; C[16, 89:149] = 97; O[16, 90:150] = 97; W[16] = 99; P = sim.band_paths(O, C, W, np.zeros(20, bool)); assert P[16] == [(-1, 90, 150)], P[16]
print("selftest OK")
