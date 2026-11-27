"""
tests/test_f14_event_learning.py - F14.1-4 (Plan v7.4)

1) TrendDetector + MVT: evento válido, funnel y descartes por criterio.
2) EventLabeler: PRE/DURING/DEATH/POST con las ventanas aprobadas.
3) NegativeSampler: 2-3 negativos, fallback, coverage y chi2.
4) Storage: trend_events/event_phases round-trip.
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import event_learning as el  # noqa: E402
import learning_db as ldb  # noqa: E402

BASE = 1_700_000_000_000
M15 = 900_000


def _s(i, price, regime='RANGE', atr=1.0, vol=1.3, adx=20,
       lo=100.0, hi=110.0):
    return {
        'id': i + 1, 'symbol': 'XUSDT', 'timestamp_15m': BASE + i * M15,
        'price': price, 'atr_pct_15m': atr, 'volume_ratio': vol,
        'adx_15m': adx, 'regime_confirmado': regime,
        'donchian_low_20': lo, 'donchian_high_20': hi,
        'rsi_15m': 50.0, 'mfm_sma5': 0.0, 'er_15m': 0.5,
        'bb_width_pct_pct': 50.0, 'pct_b': 50.0,
        'dist_to_recent_high_pct': 1.0, 'dist_to_recent_low_pct': 1.0,
        'funding_rate_8h': 0.01, 'funding_rate_1h_interp': 0.005,
        'oi_delta_5m_pct': 0.1, 'oi_delta_1h_pct': 0.2,
    }


def _serie_valida():
    # inicio 100.0 (idx1), pico 101.6 (idx2), muerte por 15m sin extremo (idx3)
    return [
        _s(0, 100.0, regime='RANGE', adx=20),
        _s(1, 100.0, regime='TREND_UP', adx=30),
        _s(2, 101.6, regime='TREND_UP', adx=31),
        _s(3, 101.1, regime='TREND_UP', adx=30),
        _s(4, 100.0, regime='RANGE', adx=20),
        _s(5, 100.0, regime='RANGE', adx=20),
        _s(6, 100.0, regime='RANGE', adx=20),
        _s(7, 100.0, regime='RANGE', adx=20),
        _s(8, 100.0, regime='RANGE', adx=20),
        _s(9, 100.0, regime='RANGE', adx=20),
    ]


def _test_detector_valido():
    det = el.TrendDetector()
    evs, funnel = det.detectar('XUSDT', _serie_valida())
    assert len(evs) == 1, evs
    ev = evs[0]
    assert ev['direction'] == 'LONG'
    assert ev['ts_inicio'] == BASE + M15
    assert ev['ts_fin'] == BASE + 3 * M15
    assert ev['death_reason'] == 'NO_NEW_EXTREME_15M', ev
    assert abs(ev['magnitud_atr'] - 1.6) < 1e-6, ev
    assert ev['niveles_cruzados'] == 3, ev
    assert funnel['valid'] == 1 and funnel['candidates'] == 1, funnel
    print('  [OK] F14.1-2: MVT valido (magnitud/levels/volumen/retrace)')


def _test_detector_descartes():
    # magnitud 1.0 < 1.5
    s = _serie_valida()
    s[2] = _s(2, 101.0, regime='TREND_UP', adx=31)
    s[3] = _s(3, 101.0, regime='TREND_UP', adx=30)
    det = el.TrendDetector()
    evs, f = det.detectar('XUSDT', s)
    assert not evs and f['discarded'].get('magnitude') == 1, f

    # niveles 1 < 2 (rango 20 -> step 1.0)
    s = _serie_valida()
    for i, snap in enumerate(s):
        snap['donchian_low_20'] = 100.0
        snap['donchian_high_20'] = 120.0
    det = el.TrendDetector()
    evs, f = det.detectar('XUSDT', s)
    assert not evs and f['discarded'].get('levels') == 1, f

    # volumen 0% < 60%
    s = _serie_valida()
    for snap in s:
        snap['volume_ratio'] = 0.5
    det = el.TrendDetector()
    evs, f = det.detectar('XUSDT', s)
    assert not evs and f['discarded'].get('volume') == 1, f

    # retrace 0.9 > 0.7
    s = _serie_valida()
    s[3] = _s(3, 100.7, regime='TREND_UP', adx=30)
    det = el.TrendDetector()
    evs, f = det.detectar('XUSDT', s)
    assert not evs and f['discarded'].get('retrace') == 1, f
    print('  [OK] F14.1-2: descartes por magnitud/levels/volumen/retrace')


def _test_labeler():
    det = el.TrendDetector()
    evs, _ = det.detectar('XUSDT', _serie_valida())
    ev = evs[0]
    ev['id'] = 7
    lab = el.EventLabeler()
    filas = lab.etiquetar(ev, _serie_valida(), [ev], BASE + 9 * M15)
    by = {}
    for f in filas:
        by.setdefault(f['phase'], []).append(f)
    assert len(by.get('PRE', [])) == 1 and by['PRE'][0]['label'] == 1
    assert by['PRE'][0]['snapshot_id'] == 1, by['PRE'][0]
    assert [f['label'] for f in by.get('DURING', [])] == [0, 1], by.get('DURING')
    assert len(by.get('DEATH', [])) == 1 and by['DEATH'][0]['label'] == 1
    assert len(by.get('POST', [])) == 1 and by['POST'][0]['label'] == 0
    assert all(f['feature_schema_version'] == 'v2.0' for f in filas)
    print('  [OK] F14.3: PRE/DURING/DEATH/POST + labels')


def _test_sampler():
    snaps = []
    # candidatos RANGE: 1 cerca (1h), 3 a 2h
    for i, ts in enumerate([BASE - 30 * 60_000, BASE + 90 * 60_000,
                            BASE + 100 * 60_000, BASE + 110 * 60_000]):
        s = _s(100 + i, 100.0, regime='RANGE')
        s['timestamp_15m'] = ts
        snaps.append(s)
    # candidatos VOLATILE: 2 cerca (1h), 1 a 2h
    for i, ts in enumerate([BASE + 3600_000 + 30 * 60_000,
                            BASE + 3600_000 + 40 * 60_000,
                            BASE + 3600_000 + 100 * 60_000]):
        s = _s(200 + i, 100.0, regime='VOLATILE')
        s['timestamp_15m'] = ts
        snaps.append(s)

    pos = [
        {'trend_event_id': 1, 'snapshot_id': 900, 'timestamp_15m': BASE,
         'phase': 'PRE', 'label': 1, 'regime': 'RANGE',
         'direction': 'LONG', 'sampling_quality': 'normal'},
        {'trend_event_id': 2, 'snapshot_id': 901,
         'timestamp_15m': BASE + 3600_000,
         'phase': 'PRE', 'label': 1, 'regime': 'VOLATILE',
         'direction': 'SHORT', 'sampling_quality': 'normal'},
    ]
    eventos = [{'id': 1, 'ts_inicio': BASE + M15},
               {'id': 2, 'ts_inicio': BASE + 3600_000 + M15}]
    filas, m = el.NegativeSampler().muestrear(pos, snaps, eventos)
    neg = [f for f in filas if f['label'] == 0]
    assert m['positives'] == 2 and m['with_negatives'] == 2, m
    assert m['coverage'] == 1.0, m
    assert m['p_pass'] is True, m
    assert len(neg) >= 4, neg
    assert all(f['trend_event_id'] is None for f in neg)
    assert all(f['sampled_for_event_id'] in (1, 2) for f in neg)
    print('  [OK] F14.3-4: sampler 2-3 negativos, coverage y chi2')


async def _test_storage():
    await ldb.init_learning_db(':memory:')
    ev = {'symbol': 'XUSDT', 'direction': 'LONG', 'regime': 'TREND_UP',
          'ts_inicio': BASE + M15, 'ts_fin': BASE + 3 * M15,
          'magnitud_atr': 1.6, 'niveles_cruzados': 3,
          'death_reason': 'NO_NEW_EXTREME_15M'}
    guardados = await ldb.guardar_trend_events_batch([ev])
    assert guardados and guardados[0]['id'], guardados
    ev['id'] = guardados[0]['id']
    lab = el.EventLabeler()
    filas = lab.etiquetar(ev, _serie_valida(), [ev], BASE + 9 * M15)
    n = await ldb.guardar_event_phases_batch(filas)
    assert n == len(filas)
    ev_db = await ldb._run(lambda: ldb._get_conn().execute(
        "SELECT COUNT(*) FROM trend_events").fetchone()[0])
    ph_db = await ldb._run(lambda: ldb._get_conn().execute(
        "SELECT COUNT(*) FROM event_phases").fetchone()[0])
    assert ev_db == 1 and ph_db == len(filas), (ev_db, ph_db)
    await ldb.close_learning_db()
    print('  [OK] F14.1-4: storage round-trip trend_events/event_phases')


def _test_registry():
    assert 'funding_rate_1h_interp' in el.FEATURE_REGISTRY_V20
    assert 'bid_ask_imbalance' in el.FEATURE_REGISTRY_V20
    for c in ('snapshot_id', 'timestamp_15m', 'sampled_for_event_id',
              'funding_rate_1h_interp', 'sampling_quality'):
        assert c in ldb.EVENT_PHASE_COLS, c
    print('  [OK] F14: registry v2.0 + columnas aprobadas (1A/2A/3A/4A)')


async def main():
    _test_detector_valido()
    _test_detector_descartes()
    _test_labeler()
    _test_sampler()
    _test_registry()
    await _test_storage()
    print('F14.1-4 event learning: PASS')


if __name__ == '__main__':
    asyncio.run(main())
