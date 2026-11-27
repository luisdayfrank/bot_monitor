"""F14.1-4 (plan v7.4): Event-Driven Learning — infraestructura.

TrendDetector + MVT -> trend_events.
EventLabeler (PRE/DURING/DEATH/POST) -> event_phases.
NegativeSampler (solo PRE) con fallback y coverage -> event_phases.

Decisiones aprobadas 2026-11-27:
  - PRE = ultimo snapshot 15m antes del inicio (<=15 min).
  - event_phases lleva snapshot_id/timestamp_15m.
  - Negativos PRE: trend_event_id NULL + sampled_for_event_id.
  - funding_rate_1h_interp en FEATURE_REGISTRY v2.0 y event_phases.
"""
import asyncio
import json
import math
from collections import defaultdict

import learning_db as ldb

PHASES = ('PRE', 'DURING', 'DEATH', 'POST')

# FEATURE_REGISTRY v2.0 (plan nuevo.txt 5.5 + C16 + gap 4A)
FEATURE_REGISTRY_V20 = [
    'rsi_15m', 'adx_15m', 'mfm_sma5', 'er_15m', 'atr_pct_15m',
    'volume_ratio', 'bb_width_pct_pct', 'pct_b',
    'dist_to_recent_high_pct', 'dist_to_recent_low_pct',
    'funding_rate_8h', 'funding_rate_1h_interp',
    'oi_delta_5m_pct', 'oi_delta_1h_pct',
    'bid_ask_imbalance', 'regime', 'direction',
]

# Columnas de features que se copian del snapshot a event_phases.
SNAPSHOT_FEATURES = [
    'rsi_15m', 'adx_15m', 'mfm_sma5', 'er_15m', 'atr_pct_15m',
    'volume_ratio', 'bb_width_pct_pct', 'pct_b',
    'dist_to_recent_high_pct', 'dist_to_recent_low_pct',
    'funding_rate_8h', 'funding_rate_1h_interp',
    'oi_delta_5m_pct', 'oi_delta_1h_pct',
]

# Limites de la escalera de fallback (C10), en ms.
MIN = 60_000
HOUR = 60 * MIN
DAY = 24 * HOUR


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _regime(s):
    return s.get('regime_confirmado') or s.get('regime') or 'UNKNOWN'


def _atr_price(s):
    price = _num(s.get('price'))
    atr_pct = _num(s.get('atr_pct_15m'))
    if not price or price <= 0:
        return None, None
    if atr_pct is None or atr_pct <= 0:
        atr_pct = 0.5
    return price * atr_pct / 100.0, atr_pct


class TrendDetector:
    """Detecta tendencias validas (MVT) sobre snapshots 15m."""

    def __init__(self, cfg=None):
        from config import CONFIG
        self.cfg = cfg or CONFIG
        self.last_funnel = {}

    def _direction(self, s):
        reg = _regime(s)
        if reg == 'TREND_UP':
            return 'LONG'
        if reg == 'TREND_DOWN':
            return 'SHORT'
        adx = _num(s.get('adx_15m')) or 0
        er = _num(s.get('er_15m')) or 0
        ema = _num(s.get('ema7_ema25_spread_pct')) or 0
        rel = _num(s.get('price_rel_ema50_pct')) or 0
        if adx >= 25 and er >= getattr(self.cfg, 'learning_breakout_min_er', 0.40):
            if ema > 0 and rel > 0:
                return 'LONG'
            if ema < 0 and rel < 0:
                return 'SHORT'
        return None

    @staticmethod
    def _levels(start_snap, precio_inicio, peak):
        lo = _num(start_snap.get('donchian_low_20'))
        hi = _num(start_snap.get('donchian_high_20'))
        if lo is None or hi is None or hi <= lo:
            return 0
        step = (hi - lo) / 20.0
        if step <= 0:
            return 0
        n0 = int((precio_inicio - lo) // step)
        n1 = int((peak - lo) // step)
        return max(0, abs(n1 - n0))

    def detectar(self, symbol, snaps):
        """Retorna (eventos_validos, funnel). Los eventos incompletos se omiten."""
        eventos = []
        candidatos = 0
        validos = 0
        descartes = defaultdict(int)
        abierto = None

        for s in snaps:
            ts = int(s.get('timestamp_15m') or 0)
            precio = _num(s.get('price'))
            atr_px, atr_pct = _atr_price(s)
            if not ts or precio is None or precio <= 0 or atr_px is None:
                continue

            if abierto is None:
                direccion = self._direction(s)
                if direccion is None:
                    continue
                candidatos += 1
                abierto = {
                    'symbol': symbol,
                    'direction': direccion,
                    'regime': _regime(s),
                    'start_snap': s,
                    'ts_inicio': ts,
                    'precio_inicio': precio,
                    'atr_px': atr_px,
                    'peak': precio,
                    'last_extreme_ts': ts,
                    'max_adx': _num(s.get('adx_15m')) or 0,
                    'vol_flags': [_num(s.get('volume_ratio')) is not None
                                  and _num(s.get('volume_ratio')) >= getattr(
                                      self.cfg, 'learning_mvt_volume_ratio', 1.2)],
                    'max_retrace': 0.0,
                }
                continue

            direccion = abierto['direction']
            vol = _num(s.get('volume_ratio'))
            abierto['vol_flags'].append(
                vol is not None and vol >= getattr(
                    self.cfg, 'learning_mvt_volume_ratio', 1.2))
            adx = _num(s.get('adx_15m')) or 0
            abierto['max_adx'] = max(abierto['max_adx'], adx)

            if direccion == 'LONG':
                if precio > abierto['peak']:
                    abierto['peak'] = precio
                    abierto['last_extreme_ts'] = ts
                drawdown = (abierto['peak'] - precio) / abierto['atr_px']
            else:
                if precio < abierto['peak']:
                    abierto['peak'] = precio
                    abierto['last_extreme_ts'] = ts
                drawdown = (precio - abierto['peak']) / abierto['atr_px']

            retrace_prev = abierto['max_retrace']
            death = None
            if drawdown >= getattr(self.cfg, 'learning_death_retrace_atr', 1.0):
                death = 'RETRACE_1ATR'
            elif (ts - abierto['last_extreme_ts']) >= (
                    getattr(self.cfg, 'learning_death_no_extreme_min', 15) * MIN):
                death = 'NO_NEW_EXTREME_15M'
            elif (abierto['max_adx'] > 0 and adx <= abierto['max_adx'] * (
                    1.0 - getattr(self.cfg, 'learning_death_adx_drop_pct', 30.0) / 100.0)):
                death = 'ADX_DROP_30PCT'
            else:
                nd = self._direction(s)
                if nd is not None and nd != direccion:
                    death = 'REVERSAL'

            if death is None:
                abierto['max_retrace'] = max(retrace_prev, drawdown)
                continue

            duracion = (ts - abierto['ts_inicio']) / MIN
            if direccion == 'LONG':
                magnitud = (abierto['peak'] - abierto['precio_inicio']) / abierto['atr_px']
            else:
                magnitud = (abierto['precio_inicio'] - abierto['peak']) / abierto['atr_px']
            niveles = self._levels(abierto['start_snap'],
                                   abierto['precio_inicio'], abierto['peak'])
            vol_sustain = (100.0 * sum(abierto['vol_flags'])
                           / len(abierto['vol_flags'])) if abierto['vol_flags'] else 0.0
            max_retrace = (retrace_prev if death == 'RETRACE_1ATR'
                           else max(retrace_prev, drawdown))

            motivos = []
            if duracion < getattr(self.cfg, 'learning_mvt_min_duration_min', 15):
                motivos.append('duration')
            if magnitud < getattr(self.cfg, 'learning_mvt_min_atr', 1.5):
                motivos.append('magnitude')
            if niveles < getattr(self.cfg, 'learning_mvt_min_levels', 2):
                motivos.append('levels')
            if vol_sustain < getattr(self.cfg, 'learning_mvt_volume_sustain_pct', 60.0):
                motivos.append('volume')
            if max_retrace > getattr(self.cfg, 'learning_mvt_max_retrace_atr', 0.7):
                motivos.append('retrace')

            if not motivos:
                validos += 1
                eventos.append({
                    'symbol': symbol,
                    'direction': direccion,
                    'regime': abierto['regime'],
                    'ts_inicio': abierto['ts_inicio'],
                    'ts_fin': ts,
                    'magnitud_atr': round(magnitud, 4),
                    'niveles_cruzados': int(niveles),
                    'death_reason': death,
                })
            else:
                for m in motivos:
                    descartes[m] += 1
            abierto = None

        self.last_funnel = {
            'candidates': candidatos,
            'valid': validos,
            'discarded': dict(descartes),
        }
        return eventos, self.last_funnel


class EventLabeler:
    """Genera filas PRE/DURING/DEATH/POST de un trend_event."""

    def __init__(self, cfg=None):
        from config import CONFIG
        self.cfg = cfg or CONFIG

    def _fila(self, event, snap, phase, label, calidad='normal'):
        fila = {
            'trend_event_id': event.get('id'),
            'sampled_for_event_id': None,
            'snapshot_id': snap.get('id'),
            'timestamp_15m': int(snap.get('timestamp_15m') or 0),
            'phase': phase,
            'label': int(label),
            'prediction': None,
            'regime': _regime(snap),
            'direction': event.get('direction'),
            'features_extra_json': json.dumps({
                'event_regime': event.get('regime'),
                'event_direction': event.get('direction'),
                'death_reason': event.get('death_reason'),
            }, ensure_ascii=False),
            'feature_schema_version': 'v2.0',
            'sampling_quality': calidad,
        }
        for f in SNAPSHOT_FEATURES:
            fila[f] = snap.get(f)
        fila['bid_ask_imbalance'] = snap.get('bid_ask_imbalance')
        return fila

    def etiquetar(self, event, snaps, next_events, max_ts):
        """Devuelve filas de las 4 fases (PRE positivo sin negativos aun)."""
        ts0 = int(event.get('ts_inicio') or 0)
        ts1 = int(event.get('ts_fin') or 0)
        if not ts0 or not ts1 or ts1 < ts0:
            return []
        filas = []

        # PRE: ultimo snapshot 15m antes del inicio (gap 1A)
        pre = [s for s in snaps
               if ts0 - 15 * MIN <= int(s.get('timestamp_15m') or 0) < ts0]
        if pre:
            filas.append(self._fila(event, pre[-1], 'PRE', 1))

        # DURING: snapshots [inicio, fin); label 1 si muere en <=15 min
        for s in snaps:
            ts = int(s.get('timestamp_15m') or 0)
            if ts0 <= ts < ts1:
                label = 1 if (ts1 - ts) <= 15 * MIN else 0
                filas.append(self._fila(event, s, 'DURING', label))

        # DEATH: snapshot en/tras la muerte; label 1 si regresa >1 ATR en 30 min
        death = [s for s in snaps if int(s.get('timestamp_15m') or 0) >= ts1]
        if death and max_ts >= ts1 + 30 * MIN:
            s_death = death[0]
            precio_muerte = _num(s_death.get('price'))
            atr_px, _ = _atr_price(s_death)
            futuros = [s for s in snaps
                       if ts1 < int(s.get('timestamp_15m') or 0) <= ts1 + 30 * MIN]
            if precio_muerte and atr_px and futuros:
                if event.get('direction') == 'LONG':
                    mov = precio_muerte - min(_num(s.get('price')) or precio_muerte
                                              for s in futuros)
                else:
                    mov = max(_num(s.get('price')) or precio_muerte
                              for s in futuros) - precio_muerte
                filas.append(self._fila(
                    event, s_death, 'DEATH', 1 if mov >= atr_px else 0))

        # POST: snapshot a +30 min; label 1 si nueva tendencia en <=60 min
        post = [s for s in snaps
                if int(s.get('timestamp_15m') or 0) >= ts1 + 30 * MIN]
        if post and max_ts >= ts1 + 90 * MIN:
            nueva = any(
                int(e.get('ts_inicio') or 0) > ts1
                and int(e.get('ts_inicio') or 0) <= ts1 + 60 * MIN
                for e in next_events if e is not event)
            filas.append(self._fila(event, post[0], 'POST', 1 if nueva else 0))

        return filas


class NegativeSampler:
    """Negativos PRE con escalera de fallback (C10) + coverage + chi2."""

    # (ventana_ms, calidad); monotona: +-1h, +-2h, +-1d, +-2d, sin limite
    _VENTANAS = [
        (HOUR, 'normal'),
        (2 * HOUR, 'normal'),
        (DAY, 'low'),
        (2 * DAY, 'low'),
        (None, 'low'),
    ]
    _CHI2_010 = {1: 2.706, 2: 4.605, 3: 6.251, 4: 7.779, 5: 9.236}

    def __init__(self, cfg=None):
        from config import CONFIG
        self.cfg = cfg or CONFIG

    def _neg_fila(self, positive, snap, calidad):
        fila = {
            'trend_event_id': None,
            'sampled_for_event_id': positive.get('trend_event_id'),
            'snapshot_id': snap.get('id'),
            'timestamp_15m': int(snap.get('timestamp_15m') or 0),
            'phase': 'PRE',
            'label': 0,
            'prediction': None,
            'regime': _regime(snap),
            'direction': positive.get('direction'),
            'features_extra_json': json.dumps({
                'sampled_for_event_id': positive.get('trend_event_id'),
            }, ensure_ascii=False),
            'feature_schema_version': 'v2.0',
            'sampling_quality': calidad,
        }
        for f in SNAPSHOT_FEATURES:
            fila[f] = snap.get(f)
        fila['bid_ask_imbalance'] = snap.get('bid_ask_imbalance')
        return fila

    def _chi2(self, pos, neg):
        regs = sorted(set(pos) | set(neg))
        tabla = []
        for reg in regs:
            a = pos.get(reg, 0)
            b = neg.get(reg, 0)
            if a + b > 0:
                tabla.append((a, b))
        if len(tabla) <= 1:
            return 0.0, True
        total = sum(a + b for a, b in tabla)
        ta = sum(a for a, _ in tabla)
        tb = sum(b for _, b in tabla)
        chi2 = 0.0
        for a, b in tabla:
            ea = (a + b) * ta / total
            eb = (a + b) * tb / total
            if ea > 0:
                chi2 += (a - ea) ** 2 / ea
            if eb > 0:
                chi2 += (b - eb) ** 2 / eb
        df = len(tabla) - 1
        crit = self._CHI2_010.get(df, 15.086)
        return chi2, chi2 < crit

    def muestrear(self, pre_positivos, snaps, eventos):
        """Devuelve (filas PRE finales, metricas)."""
        starts = [int(e.get('ts_inicio') or 0) for e in eventos]
        pos_ids = {p.get('snapshot_id') for p in pre_positivos}
        candidatos = []
        for s in snaps:
            sid = s.get('id')
            ts = int(s.get('timestamp_15m') or 0)
            if sid in pos_ids:
                continue
            if any(st - 15 * MIN <= ts < st for st in starts):
                continue
            candidatos.append(s)

        filas = []
        con_neg = 0
        descartados = 0
        pos_reg = defaultdict(int)
        neg_reg = defaultdict(int)

        for i, p in enumerate(pre_positivos):
            reg = p.get('regime')
            ts_p = int(p.get('timestamp_15m') or 0)
            objetivo = 2 if i % 2 == 0 else 3
            elegidos = []
            calidad = 'normal'
            for ventana, cal in self._VENTANAS:
                pool = []
                for s in candidatos:
                    if _regime(s) != reg:
                        continue
                    ts = int(s.get('timestamp_15m') or 0)
                    if ventana is not None and abs(ts - ts_p) > ventana:
                        continue
                    pool.append(s)
                if not pool:
                    continue
                pool.sort(key=lambda s: (abs(int(s.get('timestamp_15m') or 0) - ts_p),
                                         int(s.get('timestamp_15m') or 0)))
                if len(pool) >= objetivo:
                    elegidos = pool[:objetivo]
                    calidad = cal
                    break
                if not elegidos or len(pool) > len(elegidos):
                    elegidos = pool
                    calidad = 'low'
            if not elegidos:
                descartados += 1
                continue

            con_neg += 1
            pos_reg[reg] += 1
            p = dict(p)
            p['sampling_quality'] = calidad
            filas.append(p)
            for s in elegidos:
                filas.append(self._neg_fila(p, s, calidad))
                neg_reg[_regime(s)] += 1

        total_pos = len(pre_positivos)
        coverage = (con_neg / total_pos) if total_pos else 0.0
        if coverage < 0.70:
            for f in filas:
                if f.get('phase') == 'PRE':
                    f['sampling_quality'] = 'low'
        chi2, p_pass = self._chi2(pos_reg, neg_reg)
        return filas, {
            'positives': total_pos,
            'with_negatives': con_neg,
            'coverage': round(coverage, 4),
            'discarded': descartados,
            'chi2': round(chi2, 4),
            'p_pass': bool(p_pass),
            'low_quality': coverage < 0.70,
        }


class EventLearningPipeline:
    """Detecta eventos, etiqueta fases y muestrea negativos (idempotente)."""

    def __init__(self, le, dias=None, cfg=None):
        from config import CONFIG
        self.le = le
        self.cfg = cfg or CONFIG
        self.dias = dias or getattr(self.cfg, 'learning_event_dias', 7)
        self.detector = TrendDetector(self.cfg)
        self.labeler = EventLabeler(self.cfg)
        self.sampler = NegativeSampler(self.cfg)
        self._last_run = 0.0

    def _detectar_todos(self, snaps):
        por_symbol = defaultdict(list)
        for s in snaps:
            por_symbol[s.get('symbol')].append(s)
        eventos = []
        funnels = {}
        for sym, sym_snaps in por_symbol.items():
            evs, funnel = self.detector.detectar(sym, sym_snaps)
            funnels[sym] = funnel
            eventos.extend(evs)
        return por_symbol, eventos, funnels

    def _etiquetar_y_muestrear(self, snaps, por_symbol, all_events):
        filas = []
        pre_pos = []
        for ev in all_events:
            sym_snaps = por_symbol.get(ev.get('symbol'), [])
            sym_events = [e for e in all_events if e.get('symbol') == ev.get('symbol')]
            max_ts_sym = max(int(s.get('timestamp_15m') or 0)
                             for s in sym_snaps) if sym_snaps else 0
            for f in self.labeler.etiquetar(ev, sym_snaps, sym_events, max_ts_sym):
                if f.get('phase') == 'PRE' and f.get('label') == 1:
                    pre_pos.append(f)
                else:
                    filas.append(f)
        pre_rows, metrics = self.sampler.muestrear(pre_pos, snaps, all_events)
        filas.extend(pre_rows)
        return filas, metrics

    async def run(self, ahora=None):
        snaps = await ldb.cargar_snapshots_eventos(horas=self.dias * 24)
        if not snaps:
            print("  🧠 [F14] sin snapshots para eventos")
            return 0

        # CPU en hilo aparte: no bloquear el event loop del bot
        por_symbol, eventos, funnels = await asyncio.to_thread(
            self._detectar_todos, snaps)
        if not eventos:
            return 0
        eventos = await ldb.guardar_trend_events_batch(eventos)
        filas, metrics = await asyncio.to_thread(
            self._etiquetar_y_muestrear, snaps, por_symbol, eventos)
        n = await ldb.guardar_event_phases_batch(filas) if filas else 0

        for sym, funnel in funnels.items():
            print(f"  🧠 [F14] {sym} candidatos={funnel['candidates']} "
                  f"validos={funnel['valid']} descartes={funnel['discarded']}")
        print(f"  🧠 [F14] eventos={len(eventos)} fases={n} | "
              f"PRE={metrics['positives']} cobertura={metrics['coverage']} "
              f"descartados={metrics['discarded']} chi2={metrics['chi2']} "
              f"p>0.10={metrics['p_pass']} low={metrics['low_quality']}")
        return n
