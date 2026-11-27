"""
learning_engine.py — Learning Engine para Crypto Monitor V5.7+ (Fases 1-8)

Pilares:
  P1 DATOS    · SnapshotCollector (features por vela 15m, batch flush, RAM-first)
  P2 ENTRADAS · OutcomeLabeler + PatternLearner (memoria 3 capas con decay)
  P3 RÉGIMEN  · RegimeClassifier (determinista + histéresis) + RegimeTransitionTracker
  P4 SALIDAS  · ExitOutcomeLabeler (trayectorias MFE/MAE) + TrendEndModel
  P5 GESTIÓN  · ExitPolicyEngine (política dinámica de salida, neto de fees)
  SERVING     · SHADOW / ACTIVE refusal-first (solo rechaza, nunca promueve)

Correcciones del informe de revisión aplicadas:
  C-2: llamadas síncronas y no bloqueantes en el hot loop del executor
       (buffers RAM → flush en background; sin awaits dentro de _monitorear_grid).
  C-3: compute_confidence() se invoca ANTES de mutar state (el hook vive en
       _procesar_disparo antes de state.estado='FIRE').
  C-4: on_vela_15m() se llama justo tras actualizar indicadores_15m.
  §3A: minería con Wilson CI + control FDR (Benjamini-Hochberg) + validación
       out-of-sample entre ventanas antes de promover capa.
  §3B: labels ATR-normalizados (umbrales en k·ATR, no % fijos); features
       direccionales up/down (sin leakage de dirección).
  §3C: todo neto de fees (learning_fee_rate por lado + slippage).
  §3D: métrica primaria de refusal = ΔPnL_neto (el ratio de conteo es secundario).
  §3G: decay estandarizado: peso = 0.5 ** (edad_dias / half_life).
  F :  clasificador de régimen determinista con histéresis y duración mínima.

Solo stdlib (sqlite3, math, statistics, asyncio, threading). Cero dependencias
pesadas — LightGBM llega en Fase 9 con su propio módulo.
"""

import asyncio
import json
import math
import os
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import learning_db as ldb
from event_learning import EventLearningPipeline

from database_v5 import (  # F1.6 / F6 / F7
    cargar_near_miss_seguimientos_finalizados,
    cargar_eventos_dia,
    cargar_muestras_post_evento,
    cargar_grid_ejecuciones_por_ventana,
    cargar_niveles_grid,
    cargar_grid_outcomes,
    now_local,
)

MODEL_VERSION = "patterns_v1"

# Features minables (todas numéricas en feature_snapshots)
MINING_FEATURES = [
    'rsi_15m', 'adx_15m', 'atr_pct_15m', 'macd_hist', 'mfm_15m', 'mfm_sma5',
    'volume_ratio', 'price_rel_ema50_pct', 'price_rel_ema200_pct',
    'ema7_ema25_spread_pct', 'dist_to_recent_high_pct', 'dist_to_recent_low_pct',
    'ema50_slope_3v', 'adx_slope_3v', 'rsi_divergence', 'rsi_7_1m', 'score_macro',
    # v1.1 (F1.3)
    'bb_width_pct', 'bb_width_pct_pct', 'pct_b',
    'er_15m', 'atr_ratio_1m_15m', 'roc_4v_pct',
]

LABEL_OBJETIVOS = ['LONG_STRONG', 'SHORT_STRONG', 'NEUTRAL_RANGE', 'WHIPSAW']

TREND_END_FEATURES = ['adx_slope_3v', 'mfm_flip', 'volume_ratio',
                      'rsi_divergence', 'distancia_ema50_pct']


def _now_ms() -> int:
    return int(time.time() * 1000)


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _created_at_ms(created_at) -> int:
    """F9.3/I-F9-5: entry_rules.created_at (TIMESTAMP UTC) -> epoch ms."""
    if not created_at:
        return 0
    try:
        dt = datetime.strptime(str(created_at), "%Y-%m-%d %H:%M:%S")
        return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)
    except Exception:
        try:
            dt = datetime.fromisoformat(str(created_at))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except Exception:
            return 0


def _match_condition_json(condition_json: str, context: dict) -> bool:
    """F9.5-P1: contrato UNICO de matcheo bypass_rules / entry_rules.

    Formatos: anidado {"adx_15m": {"_min": 25, "_max": 50}} y plano
    {"adx_15m_min": 25}. Feature ausente -> no matchea (conservador).
    JSON no-dict -> False (I-F9.5-3: antes bypass lanzaba AttributeError).
    """
    import json as _json
    try:
        cond = _json.loads(condition_json)
    except Exception:
        return False
    if not isinstance(cond, dict):
        return False
    for key, threshold in cond.items():
        if isinstance(threshold, dict):
            value = context.get(key)
            if value is None:
                return False
            for op, val in threshold.items():
                if op == '_min' and value < val:
                    return False
                if op == '_max' and value > val:
                    return False
        else:
            feature = key.replace('_min', '').replace('_max', '')
            value = context.get(feature)
            if value is None:
                return False
            if '_min' in key and value < threshold:
                return False
            if '_max' in key and value > threshold:
                return False
    return True


def _clamp(x, lo, hi):
    return max(lo, min(hi, x))


def _valor_en_rango(valor: float, rango_str: str) -> bool:
    """Interpreta '(lo, hi]' de rango_valor. Tolerante a '-inf'/'+inf'/None."""
    if not rango_str:
        return True
    try:
        interior = rango_str.strip().strip('()[]')
        lo_s, hi_s = [s.strip() for s in interior.split(',')]
        lo = float(lo_s) if lo_s not in ('-inf', '') else float('-inf')
        hi = float(hi_s) if hi_s not in ('+inf', '') else float('inf')
        return lo < valor <= hi
    except Exception:
        return True


def _safe_div(a, b, default=0.0):
    try:
        if b in (0, 0.0, None) or a is None:
            return default
        return a / b
    except Exception:
        return default


# ═══════════════════════════════════════════════════════════════════════════
# Estadística (sin scipy): Wilson, Φ normal, Benjamini-Hochberg
# ═══════════════════════════════════════════════════════════════════════════
def _phi(x: float) -> float:
    """CDF de la normal estándar."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _wilson(k: float, n: float, z: float = 1.96):
    """Intervalo de Wilson para proporción k/n. Acepta conteos efectivos."""
    if n <= 0:
        return 0.0, 1.0
    p = k / n
    denom = 1 + z * z / n
    centro = (p + z * z / (2 * n)) / denom
    margen = (z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))) / denom
    return max(0.0, centro - margen), min(1.0, centro + margen)


def _p_value_diferencia(k1: float, n1: float, k2: float, n2: float) -> float:
    """p-valor (aprox. normal) para H0: p1 == p2. Prueba bilateral."""
    if n1 <= 1 or n2 <= 1:
        return 1.0
    p1, p2 = k1 / n1, k2 / n2
    p = (k1 + k2) / (n1 + n2)
    var = p * (1 - p) * (1 / n1 + 1 / n2)
    if var <= 0:
        return 1.0
    z = (p1 - p2) / math.sqrt(var)
    return 2.0 * (1.0 - _phi(abs(z)))


def _bh_fdr(pares: list, q: float = 0.10) -> list:
    """
    Benjamini-Hochberg. `pares` = [(p_value, objeto), ...].
    Retorna los objetos que sobreviven al control FDR al nivel q.
    """
    if not pares:
        return []
    pares = sorted(pares, key=lambda t: t[0])
    m = len(pares)
    umbral_max = -1.0
    for i, (p, _) in enumerate(pares, start=1):
        if p <= q * i / m:
            umbral_max = i
    if umbral_max < 0:
        return []
    return [obj for _, obj in pares[:umbral_max]]


# ═══════════════════════════════════════════════════════════════════════════
# P3 · RegimeClassifier — determinista + histéresis
# ═══════════════════════════════════════════════════════════════════════════
class RegimeClassifier:
    """
    Clasificador UNICO de regimen (6 estados) — Plan Blindado F2 + F13a.4.

    Estados (prioridad: PANIC > TRAP > TREND > VOLATILE > RANGE):
      PANIC      := atr_ratio_1m_15m > 1.5 OR roc_4v_pct < -3.0 (prioridad)
      TRAP       := |funding_rate_8h| > 0.05% AND oi_delta_1h_pct > 15%
      TREND_UP   := ema7>ema25 AND close>ema50 AND ADX>=25 AND ER(10)>=0.40
      TREND_DOWN := ema7<ema25 AND close<ema50 AND ADX>=25 AND ER(10)>=0.40
      VOLATILE   := atr_pct >= p80(atr_hist)
      RANGE      := resto

    Alias (compat bypass_rules / near_miss_labels):
      TREND_UP->BULLISH  TREND_DOWN->BEARISH
      RANGE->NEUTRAL     VOLATILE->NEUTRAL     PANIC->PANIC

    Histeresis: 4 velas consecutivas para confirmar + >=1h en el regimen
    vigente antes de cambiar. EXCEPCION: PANIC entra en la 1a vela (I47-A).
    """

    MIN_DURACION_SEG = 3600  # 1h minimo en el regimen previo (excepto PANIC)

    def __init__(self, min_velas: int = 4, ventana_atr: int = 500):
        self.min_velas = max(1, int(min_velas))
        self._atr_hist: dict = defaultdict(lambda: deque(maxlen=ventana_atr))
        self._bb_hist: dict = defaultdict(lambda: deque(maxlen=100))
        self._roc_hist: dict = defaultdict(lambda: deque(maxlen=5))
        self._candidato: dict = {}
        self._racha: dict = defaultdict(int)
        self._regimen_desde: dict = {}
        self.regimen_actual: dict = {}          # symbol -> confirmado

    def _p80(self, sym, val):
        h = list(self._atr_hist[sym])
        if len(h) < 20:
            return None
        return self._percentil(h, 80)

    def clasificar_inst(self, f: dict) -> str:
        """Regimen instantaneo (sin histeresis) desde un snapshot de features."""
        from config import CONFIG
        adx = f.get('adx_15m') or 0
        er = f.get('er_15m') or 0
        ema7 = f.get('ema7_ema25_spread_pct')
        rel50 = f.get('price_rel_ema50_pct') or 0
        atr_pct = f.get('atr_pct_15m') or 0
        atr_ratio = f.get('atr_ratio_1m_15m')
        roc_4v = f.get('roc_4v_pct') or 0

        # 1. PANIC (prioridad maxima) — I80-A: ratio normalizado por sqrt(15)
        _atr_ratio_norm = (float(atr_ratio) * (15 ** 0.5)
                           if atr_ratio is not None else 0.0)
        _panic_atr = getattr(
            CONFIG, 'learning_panic_atr_ratio_threshold', 1.5)
        _panic_roc = getattr(CONFIG, 'learning_panic_roc_threshold', -3.0)
        if _atr_ratio_norm > _panic_atr or roc_4v < _panic_roc:
            return 'PANIC'

        # 2. TRAP (F13a.4): crowding — funding alto + OI sube >15%/1h
        _funding = f.get('funding_rate_8h')
        _oi_1h = f.get('oi_delta_1h_pct')
        if _funding is not None and _oi_1h is not None:
            _trap_funding = getattr(
                CONFIG, 'learning_trap_funding_abs_pct', 0.05)
            _trap_oi = getattr(
                CONFIG, 'learning_trap_oi_delta_1h_pct', 15.0)
            if (abs(float(_funding)) > _trap_funding
                    and float(_oi_1h) > _trap_oi):
                return 'TRAP'

        # 3. TREND (ADX + ER; ER es el discriminador clave)
        _er_min = getattr(CONFIG, 'learning_breakout_min_er', 0.40)
        trend_up = (ema7 is not None and ema7 > 0 and rel50 > 0
                    and adx >= 25 and er >= _er_min)
        trend_dn = (ema7 is not None and ema7 < 0 and rel50 < 0
                    and adx >= 25 and er >= _er_min)
        if trend_up:
            return 'TREND_UP'
        if trend_dn:
            return 'TREND_DOWN'

        # 4. VOLATILE
        p80 = self._p80(f.get('symbol'), atr_pct)
        if p80 and atr_pct >= p80:
            return 'VOLATILE'

        # 5. RANGE
        return 'RANGE'

    def actualizar(self, symbol: str, f: dict) -> dict:
        """Actualiza histeresis. Retorna {'regimen','candidato','transicion'}."""
        atr_pct = f.get('atr_pct_15m') or 0
        self._atr_hist[symbol].append(atr_pct)
        bb_w_pct = f.get('bb_width_pct')
        if bb_w_pct is not None:
            self._bb_hist[symbol].append(bb_w_pct)
        roc = f.get('roc_4v_pct')
        if roc is not None:
            self._roc_hist[symbol].append(roc)

        inst = self.clasificar_inst({**f, 'symbol': symbol})

        if self._candidato.get(symbol) == inst:
            self._racha[symbol] += 1
        else:
            self._candidato[symbol] = inst
            self._racha[symbol] = 1

        transicion = None
        previo = self.regimen_actual.get(symbol, 'UNKNOWN')
        ahora = _now_ms()

        # I47 (ruta A): PANIC es emergencia -> entra en la 1a vela, sin racha
        if inst == 'PANIC' and previo != 'PANIC':
            dur_min = int((ahora - self._regimen_desde.get(symbol, ahora)) / 60000)
            transicion = (previo, 'PANIC', dur_min)
            self.regimen_actual[symbol] = 'PANIC'
            self._regimen_desde[symbol] = ahora
            return {
                'regimen': 'PANIC',
                'candidato': inst,
                'transicion': transicion,
            }

        if self._racha[symbol] >= self.min_velas:
            dur_seg = (ahora - self._regimen_desde.get(symbol, ahora)) / 1000.0
            puede_cambiar = (inst == 'PANIC'
                             or dur_seg >= self.MIN_DURACION_SEG)
            if previo != inst and puede_cambiar:
                transicion = (previo, inst, int(dur_seg / 60))
                self.regimen_actual[symbol] = inst
                self._regimen_desde[symbol] = ahora
            elif previo == 'UNKNOWN':
                # primera confirmacion (no habia regimen previo)
                self.regimen_actual[symbol] = inst
                self._regimen_desde[symbol] = ahora
        elif symbol not in self.regimen_actual:
            self.regimen_actual[symbol] = 'UNKNOWN'

        return {
            'regimen': self.regimen_actual.get(symbol, 'UNKNOWN'),
            'candidato': inst,
            'transicion': transicion,
        }

    @staticmethod
    def to_alias(regimen: str) -> str:
        """Compat con bypass_rules/near_miss_labels (BULLISH/BEARISH/NEUTRAL)."""
        return {'TREND_UP': 'BULLISH', 'TREND_DOWN': 'BEARISH',
                'RANGE': 'NEUTRAL', 'VOLATILE': 'NEUTRAL',
                'TRAP': 'NEUTRAL', 'PANIC': 'PANIC'}.get(regimen, 'NEUTRAL')

    @staticmethod
    def _percentil(vals: list, q: float):
        if not vals:
            return None
        s = sorted(vals)
        k = (len(s) - 1) * q / 100.0
        lo, hi = int(math.floor(k)), int(math.ceil(k))
        if lo == hi:
            return s[lo]
        return s[lo] + (s[hi] - s[lo]) * (k - lo)


# ═══════════════════════════════════════════════════════════════════════════
# P1 · SnapshotCollector
# ═══════════════════════════════════════════════════════════════════════════
class SnapshotCollector:
    """
    Captura features al cierre de cada vela 15m. `on_vela_15m()` es SÍNCRONO y
    solo añade a RAM (corrección C-2: nada de I/O en el hot loop). El flush a
    SQLite corre en el loop de background del LearningEngine (batch executemany).
    """

    def __init__(self, signals, regime_cls: RegimeClassifier):
        self.signals = signals
        self.regime_cls = regime_cls
        self._buffer: list = []
        self.transiciones_pendientes: list = []   # filas regime_transitions (flush batch)
        self._lock = threading.Lock()
        # P0.3: Para marcar eventos en buffer o pendientes si flush ya ocurrió
        self._pending_markings: list = []
        # Historiales ligeros para features de pendiente / divergencia
        self._ema50_hist: dict = defaultdict(lambda: deque(maxlen=6))
        self._adx_hist: dict = defaultdict(lambda: deque(maxlen=6))
        self._ci_hist: dict = defaultdict(lambda: deque(maxlen=21))  # (close, rsi)
        self._closes_15m: dict = defaultdict(lambda: deque(maxlen=25))   # (ts, close)
        self._bb_width_hist: dict = defaultdict(lambda: deque(maxlen=100))
        self._prev_fila: dict = {}
        self._ultimo_ts: dict = {}   # idempotencia por (symbol, timestamp)

    # ── hook público (1 línea en signals_v5.run) ──────────────────────────
    def on_vela_15m(self, symbol: str):
        try:
            fila = self._extraer_features(symbol)
            if fila is None:
                return
            with self._lock:
                # Idempotencia (ANEXO A §6.2): misma vela dos veces = 1 snapshot
                ultimo = self._ultimo_ts.get(symbol)
                if ultimo == fila['timestamp_15m']:
                    return
                self._ultimo_ts[symbol] = fila['timestamp_15m']
                self._buffer.append(fila)
        except Exception as e:
            print(f"  ⚠️ [LEARN] snapshot {symbol}: {e}")

    def pendientes(self) -> int:
        with self._lock:
            return len(self._buffer)

    def drenar_buffer(self) -> list:
        with self._lock:
            filas, self._buffer = self._buffer, []
        return filas

    def drenar_transiciones(self) -> list:
        with self._lock:
            filas, self.transiciones_pendientes = self.transiciones_pendientes, []
        return filas

    def ultima_fila(self, symbol: str) -> dict:
        """F2.2 (I48): ultima fila de features extraida para symbol (o {})."""
        return self._prev_fila.get(symbol) or {}

    # P0.3: Marcar evento en buffer RAM o en pending si flush ya ocurrió
    def marcar_evento(self, symbol: str, tipo: str, evento_id: int, timestamp_15m: int):
        """P0.3: Marca el snapshot en el buffer RAM (o pending) para enlazar near-miss."""
        with self._lock:
            # 1. Buscar en el buffer actual
            for fila in self._buffer:
                if fila['symbol'] == symbol and fila['timestamp_15m'] == timestamp_15m:
                    fila['evento_asociado'] = tipo
                    fila['evento_id'] = evento_id
                    return True
            # 2. Si no está (ya se hizo flush), añadir a pendientes
            self._pending_markings.append((symbol, tipo, evento_id, timestamp_15m))
            return False

    # ── extracción de features ────────────────────────────────────────────
    def _extraer_features(self, symbol: str) -> Optional[dict]:
        sg = self.signals
        i15 = sg.indicadores_15m.get(symbol)
        if not i15:
            return None
        i1m = sg.indicadores_1m.get(symbol, {}) or {}
        i4h = sg.indicadores_4h.get(symbol, {}) or {}
        state = sg.states.get(symbol)
        micro = (getattr(sg, 'micro_features', {}) or {}).get(symbol, {}) or {}

        price = float(i15.get('close') or 0)
        if price <= 0:
            return None

        ema50 = i15.get('ema50_15m')
        ema200 = i15.get('ema200_15m')
        ema7 = i15.get('ema7_15m')
        ema25 = i15.get('ema25_15m')
        adx = i15.get('adx')
        atr = i15.get('atr')
        rsi = i15.get('rsi')
        vol = i15.get('volume') or 0
        vol_sma = i15.get('volume_sma20') or 0

        # Históricos ligeros para pendientes y divergencia
        if ema50:
            self._ema50_hist[symbol].append(float(ema50))
        if adx:
            self._adx_hist[symbol].append(float(adx))
        self._ci_hist[symbol].append((price, float(rsi) if rsi is not None else None))

        ema50_slope = self._slope_3v(self._ema50_hist[symbol])
        adx_slope = self._slope_3v(self._adx_hist[symbol])
        rsi_div = self._rsi_divergencia(self._ci_hist[symbol])

        ts = int(i15.get('timestamp') or _now_ms())
        dt = datetime.fromtimestamp(ts / 1000.0, tz=timezone.utc)

        # ── F1.1: features v1.1 (I5: antes de pre_features para F2) ──
        _nueva_vela = (not self._closes_15m[symbol]
                       or self._closes_15m[symbol][-1][0] != ts)
        if _nueva_vela:
            self._closes_15m[symbol].append((ts, price))
        closes = [c for (_t, c) in self._closes_15m[symbol]]

        bb_width_pct = None
        bb_width_pct_pct = None
        pct_b = None
        if len(closes) >= 20:
            ventana = closes[-20:]
            sma20 = sum(ventana) / 20.0
            var20 = sum((c - sma20) ** 2 for c in ventana) / 20.0
            std20 = var20 ** 0.5
            if sma20 > 0:
                bb_width_pct = (4.0 * std20 / sma20) * 100.0
            if std20 > 0:
                pct_b = ((ventana[-1] - (sma20 - 2.0 * std20))
                         / (4.0 * std20))
            else:
                pct_b = 0.5
            if _nueva_vela and bb_width_pct is not None:
                hist_w = self._bb_width_hist[symbol]
                if len(hist_w) >= 30:
                    bb_width_pct_pct = (100.0 * sum(
                        1 for w in hist_w if w < bb_width_pct) / len(hist_w))
                hist_w.append(bb_width_pct)

        er_15m = None
        if len(closes) >= 11:
            c_er = closes[-11:]
            er_num = abs(c_er[-1] - c_er[0])
            er_den = sum(abs(c_er[j] - c_er[j - 1])
                         for j in range(1, len(c_er)))
            er_15m = (er_num / er_den) if er_den > 0 else 0.0

        roc_4v = None
        if len(closes) >= 5 and closes[-5] > 0:
            roc_4v = ((closes[-1] - closes[-5]) / closes[-5]) * 100.0

        atr_ratio = None
        _atr_1m = i1m.get('atr_1m')
        if _atr_1m and atr and atr > 0:
            atr_ratio = float(_atr_1m) / float(atr)

        donchian_high_20 = i15.get('donchian_high_20')   # I41-A
        donchian_low_20 = i15.get('donchian_low_20')     # I41-A
        vwap_24h = i15.get('vwap_24h')                   # I41-A

        # Régimen con histéresis
        pre_features = {
            'symbol': symbol, 'price': price, 'adx_15m': adx,
            'atr_pct_15m': _safe_div(atr * 100.0, price) if atr else 0.0,
            'ema7_ema25_spread_pct': _safe_div((ema7 - ema25) * 100.0, ema25) if (ema7 and ema25) else None,
            'price_rel_ema50_pct': _safe_div((price - ema50) * 100.0, ema50) if ema50 else 0.0,
            'er_15m': er_15m,
            'atr_ratio_1m_15m': atr_ratio,
            'roc_4v_pct': roc_4v,
            'funding_rate_8h': micro.get('funding_rate_8h'),
            'oi_delta_5m_pct': micro.get('oi_delta_5m_pct'),
            'oi_delta_1h_pct': micro.get('oi_delta_1h_pct'),
        }
        reg = self.regime_cls.actualizar(symbol, pre_features)

        atr_pct = _safe_div(atr * 100.0, price) if atr else None

        fila = {
            'symbol': symbol,
            'timestamp_15m': ts,
            'price': price,
            'regime': reg['candidato'],
            'regime_confirmado': reg['regimen'],

            'rsi_15m': rsi,
            'adx_15m': adx,
            'atr_pct_15m': atr_pct,
            'macd_hist': i15.get('macd_hist'),
            'macd_hist_prev': i15.get('macd_hist_prev'),
            'mfm_15m': i15.get('mfm_15m'),
            'mfm_sma5': i15.get('mfm_sma5'),
            'volume_ratio': _safe_div(vol, vol_sma) if vol_sma else None,

            'price_rel_ema50_pct': _safe_div((price - ema50) * 100.0, ema50) if ema50 else None,
            'price_rel_ema200_pct': _safe_div((price - ema200) * 100.0, ema200) if ema200 else None,
            'ema7_ema25_spread_pct': _safe_div((ema7 - ema25) * 100.0, ema25) if (ema7 and ema25) else None,
            'dist_to_recent_high_pct': _safe_div(((i15.get('recent_high') or 0) - price) * 100.0, price) if i15.get('recent_high') else None,
            'dist_to_recent_low_pct': _safe_div((price - (i15.get('recent_low') or 0)) * 100.0, price) if i15.get('recent_low') else None,
            'ema50_slope_3v': ema50_slope,
            'adx_slope_3v': adx_slope,
            'rsi_divergence': 1 if rsi_div else 0,

            # F1.1 features v1.1
            'bb_width_pct': bb_width_pct,
            'bb_width_pct_pct': bb_width_pct_pct,
            'pct_b': pct_b,
            'er_15m': er_15m,
            'donchian_high_20': donchian_high_20,
            'donchian_low_20': donchian_low_20,
            'atr_ratio_1m_15m': atr_ratio,
            'roc_4v_pct': roc_4v,
            'vwap_24h': vwap_24h,

            # F13a v1.2 — microestructura funding/OI
            'funding_rate_8h': micro.get('funding_rate_8h'),
            'funding_rate_1h_interp': micro.get('funding_rate_1h_interp'),
            'oi_delta_5m_pct': micro.get('oi_delta_5m_pct'),
            'oi_delta_1h_pct': micro.get('oi_delta_1h_pct'),

            'rsi_7_1m': i1m.get('rsi_7'),
            'wick_upper_pct_1m': i1m.get('wick_upper_pct'),
            'wick_lower_pct_1m': i1m.get('wick_lower_pct'),
            'body_direction_1m': i1m.get('body_direction'),
            'mecha_short_1m': 1 if i1m.get('mecha_valida_short') else 0,
            'mecha_long_1m': 1 if i1m.get('mecha_valida_long') else 0,

            'ema200_4h': i4h.get('ema200_4h'),
            'close_4h': i4h.get('close'),

            # UTC (corrección §3B: sin DST, mercado 24/7)
            'hora_sin': round(math.sin(2 * math.pi * dt.hour / 24.0), 6),
            'hora_cos': round(math.cos(2 * math.pi * dt.hour / 24.0), 6),
            'dia_semana': dt.weekday(),

            'score_macro': getattr(state, 'score_macro_actual', None),
            'estado_maquina': getattr(state, 'estado', None),
            'evento_asociado': None,
            'evento_id': None,
            'feature_schema_version': 'v1.2',   # F13a: funding/OI (ANEXO A §2.2)
        }

        # Transición de régimen confirmada → fila para regime_transitions
        if reg.get('transicion'):
            from_reg, to_reg, dur_min = reg['transicion']
            prev = self._prev_fila.get(symbol, {})
            with self._lock:
                self.transiciones_pendientes.append({
                    'symbol': symbol,
                    'timestamp_15m': ts,
                    'from_regime': from_reg,
                    'to_regime': to_reg,
                    'adx_15m': fila['adx_15m'],
                    'adx_slope_3v': fila['adx_slope_3v'],
                    'mfm_sma5': fila['mfm_sma5'],
                    'mfm_flip': 1 if (prev.get('mfm_sma5') is not None and fila['mfm_sma5'] is not None
                                      and prev['mfm_sma5'] * fila['mfm_sma5'] < 0) else 0,
                    'volume_ratio': fila['volume_ratio'],
                    'rsi_15m': fila['rsi_15m'],
                    'atr_pct_15m': fila['atr_pct_15m'],
                    'precio_antes': prev.get('price'),
                    'precio_despues': price,
                    'duracion_regimen_previo_min': dur_min,
                    'fue_transicion_real': None,
                    'tiempo_confirmacion_min': None,
                })
        self._prev_fila[symbol] = fila
        return fila

    @staticmethod
    def _slope_3v(hist: deque):
        if len(hist) < 4:
            return None
        actual, prev = hist[-1], hist[-4]
        return _safe_div((actual - prev) * 100.0, prev) if prev else None

    @staticmethod
    def _rsi_divergencia(hist: deque):
        """Divergencia simple: precio HH con RSI HL (o precio LL con RSI HL)."""
        if len(hist) < 21:
            return 0
        prev = list(hist)[:20]
        act_close, act_rsi = hist[-1]
        closes = [c for c, _ in prev if c is not None]
        rsis = [r for _, r in prev if r is not None]
        if not closes or not rsis or act_rsi is None:
            return 0
        precio_hh = act_close > max(closes)
        precio_ll = act_close < min(closes)
        rsi_debil = act_rsi < max(rsis) - 2
        rsi_fuerte = act_rsi > min(rsis) + 2
        return 1 if ((precio_hh and rsi_debil) or (precio_ll and rsi_fuerte)) else 0


# ═══════════════════════════════════════════════════════════════════════════
# P2 · OutcomeLabeler — labels ATR-normalizados, netos de fees
# ═══════════════════════════════════════════════════════════════════════════
class OutcomeLabeler:
    """
    Etiqueta snapshots maduros (>=8h) con retornos 1h/4h/8h + excursiones
    up/down + label_class. Umbrales en k·ATR (corrección §3B):

        u    := atr_pct_15m del snapshot (fallback 0.5%)
        r4   := ret_4h_pct / u
        up   := up_excursion_pct / u ; dn := down_excursion_pct / u

        LONG_STRONG    := r4 >= +1.0 y up >= 1.5
        SHORT_STRONG   := r4 <= -1.0 y dn >= 1.5
        WHIPSAW        := up >= 1.0 y dn >= 1.0 y |r4| < 0.3
        NEUTRAL_RANGE  := |r4| < 0.5 y up < 1.0 y dn < 1.0
        MIXED          := resto

    ret_4h_neto_pct = ret_4h_pct - 2*fee_pct (corrección §3C).
    """

    def __init__(self, velas_loader: Callable, fee_pct: float = 0.05,
                 madurez_ms: int = 8 * 3600 * 1000):
        self.velas_loader = velas_loader          # async (symbol, tf, limit) -> list[dict]
        self.fee_pct = fee_pct
        self.madurez_ms = madurez_ms

    async def sincronizar_velas(self, symbols: list, limit: int = 1500):
        """Job de sync MySQL → mirror SQLite (corrección C-1: app-level, no trigger)."""
        total = 0
        for symbol in symbols:
            try:
                velas = await self.velas_loader(symbol, '15m', limit)
                if velas:
                    total += await ldb.upsert_velas_mirror(symbol, velas)
            except Exception as e:
                print(f"  ⚠️ [LEARN] sync velas {symbol}: {e}")
        return total

    async def procesar_pendientes(self, symbols: list, max_lote: int = 500) -> int:
        ahora = _now_ms()
        pendientes = await ldb.cargar_snapshots_sin_label(ahora - self.madurez_ms, max_lote)
        if not pendientes:
            return 0

        por_symbol = defaultdict(list)
        for s in pendientes:
            por_symbol[s['symbol']].append(s)

        labels = []
        for symbol, snaps in por_symbol.items():
            ts_min = min(s['timestamp_15m'] for s in snaps)
            ts_max = max(s['timestamp_15m'] for s in snaps)
            velas = await ldb.cargar_velas_mirror(symbol, ts_min - 3600_000,
                                                  ts_max + 8 * 3600_000)
            if not velas:
                # ANEXO A §3 (adaptado): sin mirror cubierto → sync desde
                # MySQL antes de concluir que no hay datos
                await self.sincronizar_velas([symbol])
                velas = await ldb.cargar_velas_mirror(symbol, ts_min - 3600_000,
                                                      ts_max + 8 * 3600_000)
            if not velas:
                continue
            for s in snaps:
                lab = self._etiquetar(s, velas)
                if lab:
                    labels.append(lab)

        if labels:
            await ldb.guardar_pattern_labels_batch(labels)
        return len(labels)

    def _etiquetar(self, snap: dict, velas: list) -> Optional[dict]:
        ts = int(snap['timestamp_15m'])
        price = float(snap['price'])
        if price <= 0:
            return None

        futuras = [v for v in velas if v['timestamp'] > ts]
        if len(futuras) < 4:
            return None                      # todavía no hay horizonte completo

        def _close_a(ms_offset):
            objetivo = ts + ms_offset
            cand = [v for v in futuras if v['timestamp'] <= objetivo]
            return float(cand[-1]['close']) if cand else None

        c1h = _close_a(1 * 3600_000)
        c4h = _close_a(4 * 3600_000)
        c8h = _close_a(8 * 3600_000)
        if c4h is None:
            return None

        ventana = [v for v in futuras if v['timestamp'] <= ts + 8 * 3600_000]
        highs = [float(v['high']) for v in ventana if v.get('high') is not None]
        lows = [float(v['low']) for v in ventana if v.get('low') is not None]
        if not highs or not lows:
            return None

        up_pct = (max(highs) - price) / price * 100.0
        dn_pct = (price - min(lows)) / price * 100.0
        idx_hi = highs.index(max(highs))
        idx_lo = lows.index(min(lows))

        ret_1h = (c1h / price - 1) * 100.0 if c1h else None
        ret_4h = (c4h / price - 1) * 100.0
        ret_8h = (c8h / price - 1) * 100.0 if c8h else None

        u = snap.get('atr_pct_15m') or 0.5
        u = u if u > 0 else 0.5
        r4 = ret_4h / u
        up = up_pct / u
        dn = dn_pct / u

        if r4 >= 1.0 and up >= 1.5:
            label = 'LONG_STRONG'
        elif r4 <= -1.0 and dn >= 1.5:
            label = 'SHORT_STRONG'
        elif up >= 1.0 and dn >= 1.0 and abs(r4) < 0.3:
            label = 'WHIPSAW'
        elif abs(r4) < 0.5 and up < 1.0 and dn < 1.0:
            label = 'NEUTRAL_RANGE'
        else:
            label = 'MIXED'

        return {
            'snapshot_id': snap['id'],
            'symbol': snap['symbol'],
            'timestamp_15m': ts,
            'ret_1h_pct': ret_1h,
            'ret_4h_pct': ret_4h,
            'ret_8h_pct': ret_8h,
            'ret_4h_neto_pct': ret_4h - 2 * self.fee_pct,
            'mfe_pct': up_pct,
            'mae_pct': dn_pct,
            'up_excursion_pct': up_pct,
            'down_excursion_pct': dn_pct,
            'mfe_minuto': idx_hi * 15,
            'mae_minuto': idx_lo * 15,
            'label_class': label,
            # ANEXO A §2.2: trazabilidad de qué lógica generó este label
            'labeler_version': 'v1.0_ret8h',
            'labeler_params_json': json.dumps({
                'umbral_k_atr': {'LONG': 1.0, 'SHORT': -1.0, 'excursion': 1.5,
                                 'whipsaw': 0.3, 'neutral': 0.5},
                'ventana_h': 8, 'fee_pct': self.fee_pct}, ensure_ascii=False),
        }


# ═══════════════════════════════════════════════════════════════════════════
# P2 · PatternLearner — quintiles + decay + Wilson + FDR + 3 capas
# ═══════════════════════════════════════════════════════════════════════════
class PatternLearner:
    """
    Minado por (symbol, regime, feature, bucket Q1-Q5, label_objetivo).

    Peso por decaimiento (corrección §3G):
        peso = 0.5 ** (edad_dias / half_life)

    Aceptación de patrón (corrección §3A):
        lift >= learning_min_lift (1.5)
        lift_lower (Wilson 95%) >= learning_min_lift_lower (1.2)
        n_entero >= learning_min_n (40)
        sobrevive a Benjamini-Hochberg q=learning_fdr_q (0.10)

    Promoción de capas (validación entre ventanas, nunca solo reloj):
        SHORT(30d) válido también en MEDIUM(180d)          -> MEDIUM
        MEDIUM con lift>=1.3 en 3 corridas seguidas        -> LONG (STABLE)
        LONG con lift<1.0 en 2 corridas seguidas           -> SUSPENDED
        SUSPENDED 2 meses                                  -> DEPRECATED
        Nunca se borra: pattern_history lo guarda todo.
    """

    def __init__(self, half_life_dias: float = 125.0, min_lift: float = 1.5,
                 min_lift_lower: float = 1.2, min_n: int = 40,
                 fdr_q: float = 0.10):
        self.half_life_dias = half_life_dias
        self.min_lift = min_lift
        self.min_lift_lower = min_lift_lower
        self.min_n = min_n
        self.fdr_q = fdr_q

    # ── utilidades ────────────────────────────────────────────────────────
    def _peso(self, ts_ms: int, ahora_ms: int) -> float:
        edad_dias = max(0.0, (ahora_ms - ts_ms) / 86400_000.0)
        return 0.5 ** (edad_dias / self.half_life_dias)

    @staticmethod
    def _quintiles_ponderados(valores: list, pesos: list):
        """Cortes Q1..Q5 ponderados por peso. Retorna lista de 4 cortes."""
        pares = sorted(zip(valores, pesos), key=lambda t: t[0])
        total = sum(p for _, p in pares) or 1.0
        cortes, acum = [], 0.0
        for i, (v, p) in enumerate(pares):
            acum += p
            while len(cortes) < 4 and acum >= total * (len(cortes) + 1) / 5.0:
                cortes.append(v)
        while len(cortes) < 4:
            cortes.append(pares[-1][0] if pares else 0.0)
        return cortes

    @staticmethod
    def _bucket(v: float, cortes: list) -> str:
        for i, c in enumerate(cortes):
            if v <= c:
                return f"Q{i + 1}"
        return "Q5"

    # ── minería sobre una ventana ─────────────────────────────────────────
    def minar_ventana(self, rows: list, ahora_ms: int, symbol: str, regime: str,
                      ventana_nombre: str) -> list:
        """Retorna patrones candidatos (con estadísticas) de una ventana."""
        # Ponderar por decay
        datos = []
        for r in rows:
            w = self._peso(int(r['timestamp_15m']), ahora_ms)
            datos.append({**r, '_w': w})

        # Baselines por label (ponderados)
        W = sum(d['_w'] for d in datos) or 1.0
        base = {}
        for lab in LABEL_OBJETIVOS:
            base[lab] = sum(d['_w'] for d in datos if d['label_class'] == lab) / W

        candidatos = []
        pares_fdr = []

        for feature in MINING_FEATURES:
            filas = [d for d in datos if d.get(feature) is not None]
            if len(filas) < self.min_n:
                continue
            valores = [float(d[feature]) for d in filas]
            pesos = [d['_w'] for d in filas]
            cortes = self._quintiles_ponderados(valores, pesos)

            for qi in range(5):
                bucket = f"Q{qi + 1}"
                grupo = [d for d in filas
                         if self._bucket(float(d[feature]), cortes) == bucket]
                if not grupo:
                    continue
                n_eff = sum(d['_w'] for d in grupo)
                n_entero = len(grupo)
                if n_entero < max(10, self.min_n // 4):
                    continue

                for lab in LABEL_OBJETIVOS:
                    k_eff = sum(d['_w'] for d in grupo if d['label_class'] == lab)
                    p_local = k_eff / n_eff if n_eff > 0 else 0.0
                    p_base = base.get(lab, 0.0)
                    if p_base <= 0.001:
                        continue
                    lift = p_local / p_base
                    lo_loc, hi_loc = _wilson(k_eff, n_eff)
                    k_base = sum(d['_w'] for d in datos if d['label_class'] == lab)
                    lo_base, hi_base = _wilson(k_base, W)
                    lift_lower = lo_loc / hi_base if hi_base > 0 else 0.0
                    p_val = _p_value_diferencia(k_eff, n_eff, k_base - k_eff, W - n_eff)

                    if lift < self.min_lift * 0.8:      # pre-filtro barato
                        continue

                    key = f"{symbol}|{regime}|{feature}|{bucket}|{lab}"
                    cand = {
                        'pattern_key': key,
                        'symbol': symbol,
                        'regime': regime,
                        'feature': feature,
                        'bucket': bucket,
                        'rango_valor': self._rango_str(feature, bucket, cortes),
                        'label_objetivo': lab,
                        'p_local': round(p_local, 4),
                        'p_baseline': round(p_base, 4),
                        'lift': round(lift, 3),
                        'lift_lower': round(lift_lower, 3),
                        'p_value': round(p_val, 6),
                        'n': round(n_eff, 1),
                        'n_entero': n_entero,
                        'ventana': ventana_nombre,
                    }
                    candidatos.append(cand)
                    pares_fdr.append((p_val, cand))

        # Control FDR (corrección §3A)
        supervivientes = set(id(c) for c in _bh_fdr(pares_fdr, self.fdr_q))
        out = []
        for c in candidatos:
            if (id(c) in supervivientes
                    and c['lift'] >= self.min_lift
                    and c['lift_lower'] >= self.min_lift_lower
                    and c['n_entero'] >= self.min_n):
                out.append(c)
        return out

    @staticmethod
    def _rango_str(feature, bucket, cortes):
        idx = int(bucket[1]) - 1
        lo = "-inf" if idx == 0 else f"{cortes[idx - 1]:.4f}"
        hi = "+inf" if idx == 4 else f"{cortes[idx]:.4f}"
        return f"({lo}, {hi}]"

    # ── consolidación de capas ────────────────────────────────────────────
    async def consolidar_capas(self, symbol: str, por_ventana: dict,
                               generado_utc: str):
        """
        por_ventana = {'SHORT': [cands], 'MEDIUM': [cands], 'LONG': [cands]}
        Aplica reglas de promoción/suspensión contra el estado previo en DB.
        """
        previos = {(p['pattern_key'], p['capa']): p
                   for p in await ldb.cargar_learned_patterns(symbol)}
        keys_previas = defaultdict(list)
        for (key, capa), p in previos.items():
            keys_previas[key].append(p)

        filas, historial = [], []

        for ventana, capa in (('SHORT', 'SHORT'), ('MEDIUM', 'MEDIUM'), ('LONG', 'LONG')):
            for c in por_ventana.get(ventana, []):
                previos_key = keys_previas.get(c['pattern_key'], [])
                status = 'ACTIVE'
                n_ventanas = 1
                primera = generado_utc

                if previos_key:
                    p0 = previos_key[0]
                    primera = p0.get('primera_deteccion_utc') or generado_utc
                    n_ventanas = int(p0.get('n_ventanas_valido') or 0) + 1
                    if p0.get('status') == 'SUSPENDED':
                        status = 'ACTIVE'          # revalidado → rehabilitación
                        n_ventanas = 1

                # Promociones basadas en validación entre ventanas
                if capa == 'MEDIUM' and not any(p['capa'] == 'MEDIUM'
                                                for p in previos_key):
                    status = 'ACTIVE'
                if capa == 'LONG' and n_ventanas >= 3 and c['lift'] >= 1.3:
                    status = 'STABLE'

                fila = {**c, 'capa': capa, 'status': status,
                        'key_format_version': 'v1_raw',   # ANEXO A §2.3
                        'n_ventanas_valido': n_ventanas, 'peso_actual': 1.0,
                        'primera_deteccion_utc': primera,
                        'ultima_validacion_utc': generado_utc,
                        'generado_utc': generado_utc}
                filas.append(fila)
                historial.append({
                    'pattern_key': c['pattern_key'], 'symbol': symbol,
                    'regime': c['regime'], 'feature': c['feature'],
                    'bucket': c['bucket'], 'label_objetivo': c['label_objetivo'],
                    'lift': c['lift'], 'lift_lower': c['lift_lower'],
                    'n': c['n'], 'p_local': c['p_local'], 'capa': capa,
                    'status': status, 'ventana_inicio_utc': ventana,
                    'registrado_utc': generado_utc,
                })

        # Degradaciones: LONG contradicho o SUSPENDED prolongado
        claves_vivas = set(c['pattern_key'] for c in
                           [x for v in por_ventana.values() for x in v])
        ahora = datetime.now(timezone.utc)
        for (key, capa), p in previos.items():
            if key in claves_vivas:
                continue
            status = p.get('status')
            nueva = None
            if status == 'STABLE' and capa == 'LONG':
                n = int(p.get('n_ventanas_valido') or 0) + 1
                nueva = {**p, 'n_ventanas_valido': 0, 'generado_utc': generado_utc,
                         'status': 'SUSPENDED' if n >= 2 else status}
            elif status == 'SUSPENDED':
                ult = p.get('ultima_validacion_utc')
                meses = 3
                if ult:
                    try:
                        dt_ult = datetime.fromisoformat(ult)
                        meses = (ahora - dt_ult).days / 30.0
                    except Exception:
                        pass
                nueva = {**p, 'generado_utc': generado_utc,
                         'status': 'DEPRECATED' if meses >= 2 else status}
            if nueva:
                filas.append(nueva)

        if filas:
            await ldb.guardar_learned_patterns_batch(filas)
        if historial:
            await ldb.guardar_pattern_history_batch(historial)
        return len(filas)

    # ── F2.2: Minería de reglas de bypass por régimen (Wilson CI) ──
    async def minar_bypasses(self, min_samples: int = 30,
                             min_wilson_lower: float = 0.55,
                             min_lift: float = 1.5,
                             max_fnr_baseline: float = 0.5) -> list:
        """
        F0.1: minera con baseline + lift (antes solo FN -> win_rate == 1.0).

        Carga TODOS los labels (FN + OK) de los ultimos 90 dias:
          1. Baseline global p_base = P(falso_negativo)
          2. Por (direction, regime, tipo_rechazo) y bin de features:
             p_fn = P(FN | bin), lift = p_fn / p_base, Wilson sobre (n_fn, n_bin)
          3. Acepta si: lo > p_base*1.1 AND lo >= min_wilson_lower
             AND lift >= min_lift            (I34-A)
          4. Mejor bin por clave (I35-B); guarda en bypass_rules (is_active=0)

        max_fnr_baseline se conserva en la firma (plan literal, sin uso).
        """
        rows = await ldb.cargar_near_miss_labels_todas()
        if len(rows) < min_samples * 2:
            print("  [BYPASS] F0.1: sin labels (FN+OK) suficientes para minar")
            return []

        # Baseline global de FNR
        total_fn = sum(1 for r in rows if r.get('falso_negativo'))
        p_base = total_fn / len(rows)

        # Agrupar por (direction, regime, rejected_filter)
        grupos = defaultdict(list)
        for r in rows:
            key = (r.get('direction') or 'UNKNOWN',
                   r.get('regime') or 'NEUTRAL',
                   r.get('tipo_rechazo') or 'DESCONOCIDO')
            grupos[key].append(r)

        candidatos = []
        for (direction, regime, rf), filas_grupo in grupos.items():
            if len(filas_grupo) < min_samples:
                continue

            mejor = None  # (win_rate, wilson_lower, condition_json, n_bin)
            for condition_json, filas_bin in self._generar_bins_bypass(filas_grupo):
                n_bin = len(filas_bin)
                if n_bin < min_samples:
                    continue
                n_fn = sum(1 for f in filas_bin if f.get('falso_negativo'))
                p_fn = n_fn / n_bin
                lo, _ = _wilson(n_fn, n_bin)
                lift = p_fn / p_base if p_base > 0 else 0.0
                # Condicion de aceptacion: baseline + lift + Wilson (I34-A)
                if lo > p_base * 1.1 and lo >= min_wilson_lower and lift >= min_lift:
                    if (mejor is None or p_fn > mejor[0]
                            or (p_fn == mejor[0] and lo > mejor[1])):
                        mejor = (p_fn, lo, condition_json, n_bin)

            if mejor:
                p_fn, lo, condition_json, n_bin = mejor
                candidatos.append({
                    'symbol': None,          # Regla global por defecto
                    'direction': direction,
                    'regime': regime,
                    'rejected_filter': rf,
                    'condition_json': condition_json,
                    'n_occurrences': n_bin,
                    'win_rate': round(p_fn, 4),
                    'wilson_lower': round(lo, 4),
                    'is_active': 0,          # SHADOW; promote/demote automatico
                })

        if candidatos:
            await ldb.guardar_bypass_rules_batch(candidatos)
            print(f"  [BYPASS] F0.1: {len(candidatos)} reglas candidatas "
                  f"(baseline={p_base:.3f}, lift>={min_lift})")

        return candidatos

    def _generar_bins_bypass(self, filas: list, feature_keys: list = None,
                             bins_def: dict = None) -> list:
        """
        Genera combinaciones de bins de features.

        F0.1: defaults = bypass (comportamiento intacto).
        F7 (I84): feature_keys/bins_def parametrizables para F7.3 (atr_pct) y
        F7.4 (features propias de breakout_labels).
        Retorna lista de (condition_json, filas_que_coinciden).
        """
        import json as _json

        if feature_keys is None:
            feature_keys = ['adx_15m', 'rsi_15m', 'ema200_dist_pct']
        if bins_def is None:
            bins_def = {
                'adx_15m': [25, 40, 50, 60],
                'rsi_15m': [25, 30, 70, 75],
                'ema200_dist_pct': [-2.0, -1.0, -0.5, 0.0, 0.5, 1.0, 2.0],
            }

        # Generar condiciones combinando umbrales min/max por feature
        resultados = []

        # Estrategia simple: probar condiciones individuales y pares
        for fk in feature_keys:
            valores = sorted(set(
                f.get(fk) for f in filas if f.get(fk) is not None
            ))
            if not valores:
                continue
            umbrales = bins_def.get(fk, [])
            for umb in umbrales:
                # Condicion: fk >= umb
                cond_min = {fk: {'_min': umb}}
                filas_min = [f for f in filas
                             if f.get(fk) is not None and f[fk] >= umb]
                if len(filas_min) >= 10:
                    resultados.append((_json.dumps(cond_min), filas_min))

                # Condicion: fk <= umb
                cond_max = {fk: {'_max': umb}}
                filas_max = [f for f in filas
                             if f.get(fk) is not None and f[fk] <= umb]
                if len(filas_max) >= 10:
                    resultados.append((_json.dumps(cond_max), filas_max))

        # Combinaciones de pares (para reglas mas específicas)
        for i, fk1 in enumerate(feature_keys):
            for fk2 in feature_keys[i+1:]:
                vals1 = [f.get(fk1) for f in filas if f.get(fk1) is not None]
                vals2 = [f.get(fk2) for f in filas if f.get(fk2) is not None]
                if not vals1 or not vals2:
                    continue
                umb1_list = bins_def.get(fk1, []) or [sorted(vals1)[len(vals1)//2]]
                umb2_list = bins_def.get(fk2, []) or [sorted(vals2)[len(vals2)//2]]
                for u1 in umb1_list:
                    for u2 in umb2_list:
                        cond = {fk1: {'_min': u1}, fk2: {'_min': u2}}
                        filas_c = [f for f in filas
                                   if f.get(fk1) is not None and f[fk1] >= u1
                                   and f.get(fk2) is not None and f[fk2] >= u2]
                        if len(filas_c) >= 10:
                            resultados.append((_json.dumps(cond), filas_c))

        return resultados


    async def minar_fires(self, min_samples: int = 30,
                          min_lift_block: float = 0.7) -> list:
        """F7.2: entry_rules FIRE (ALLOW/BLOCK) con baseline + lift + Wilson."""
        rows = await ldb.cargar_fire_labels(horas=24 * 90)
        if len(rows) < min_samples * 2:
            print("  [ENTRY-MINE] FIRE: sin labels suficientes")
            return []

        total_win = sum(1 for r in rows if r.get('rentable_neto_2h'))
        p_base = total_win / len(rows)

        grupos = defaultdict(list)
        for r in rows:
            grupos[(r.get('direction'), r.get('regime'))].append(r)

        candidatos = []
        for (direction, regime), filas in grupos.items():
            if len(filas) < min_samples:
                continue
            # F9.5-P2 (I94/I-F9.5-1): p_base=0 => TODOS pierden => una
            # regla global BLOCK por grupo (condition_json='{}').
            if p_base == 0:
                wins_g = sum(1 for f in filas if f.get('rentable_neto_2h'))
                if wins_g == 0:
                    lo, _hi = _wilson(0, len(filas))
                    candidatos.append({
                        'tipo_entrada': 'FIRE', 'accion': 'BLOCK',
                        'symbol': None, 'direction': direction,
                        'regime': regime, 'condition_json': '{}',
                        'score_bonus': 0, 'n_occurrences': len(filas),
                        'win_rate': 0.0, 'wilson_lower': round(lo, 4),
                        'lift_vs_baseline': None, 'is_active': 0,
                    })
                continue
            for cond_json, filas_bin in self._generar_bins_bypass(filas):
                n = len(filas_bin)
                if n < min_samples:
                    continue
                wins = sum(1 for f in filas_bin if f.get('rentable_neto_2h'))
                win_rate = wins / n
                lo, hi = _wilson(wins, n)
                lift = win_rate / p_base if p_base > 0 else 0.0

                if hi < p_base * 0.9 and lift < min_lift_block:
                    accion = 'BLOCK'
                elif lo > p_base * 1.2 and lift >= 1.5:
                    accion = 'ALLOW'
                else:
                    continue
                candidatos.append({
                    'tipo_entrada': 'FIRE', 'accion': accion,
                    'symbol': None, 'direction': direction, 'regime': regime,
                    'condition_json': cond_json, 'score_bonus': 0,
                    'n_occurrences': n, 'win_rate': round(win_rate, 4),
                    'wilson_lower': round(lo, 4),
                    'lift_vs_baseline': round(lift, 2),
                    'is_active': 0,
                })

        if candidatos:
            await ldb.guardar_entry_rules_batch(candidatos)
        print(f"  [ENTRY-MINE] FIRE: {len(candidatos)} reglas "
              f"(baseline={p_base:.3f})")
        return candidatos


    async def minar_neutral_grids(self, min_samples: int = 30) -> list:
        """F7.3: features de entrada NEUTRAL vs exito del grid.

        Exito = n_roundtrips >= 3 AND pnl_real > 0.

        I90 Ruta A: se filtran SOLO grids engine_version>=2. Los legacy
        (engine_version=1) no tienen grid_niveles -> n_roundtrips=0 por
        construccion -> hundirian p_base y duplicarian el lift de reglas
        espurias (falso ALLOW con win_rate=0.60 y lift real 1.5).
        """
        outcomes = await cargar_grid_outcomes(
            dias=90, direction='NEUTRAL', engine_version_min=2)
        if len(outcomes) < min_samples * 2:
            print("  [ENTRY-MINE] NEUTRAL: sin grids v2 suficientes")
            return []

        def _es_exito(o):
            # F12.2 (plan v7) — B2: éxito NETO de fees. pnl_real de Binance es
            # GROSS (realizedPnl no incluye commission); antes solo se exigía >0.
            return (o.get('n_roundtrips', 0) >= 3
                    and ((o.get('pnl_real') or 0)
                         - (o.get('fees_real') or 0)) > 0)

        total_exitos = sum(1 for o in outcomes if _es_exito(o))
        p_base = total_exitos / len(outcomes)

        feas = ['adx_15m', 'rsi_15m', 'ema200_dist_pct', 'atr_pct_15m']
        bins = {
            'adx_15m': [25, 40, 50, 60],
            'rsi_15m': [25, 30, 70, 75],
            'ema200_dist_pct': [-2.0, -1.0, -0.5, 0.0, 0.5, 1.0, 2.0],
            'atr_pct_15m': [0.5, 1.0, 1.5, 2.0],
        }

        candidatos = []
        # F9.5-P2 (I94/I-F9.5-1): p_base=0 => una regla global BLOCK.
        # El bin-loop de abajo no produce nada con p_base=0 (lift=0).
        if p_base == 0 and len(outcomes) >= min_samples:
            lo, _hi = _wilson(0, len(outcomes))
            candidatos.append({
                'tipo_entrada': 'NEUTRAL', 'accion': 'BLOCK',
                'symbol': None, 'direction': 'NEUTRAL', 'regime': None,
                'condition_json': '{}', 'score_bonus': 0,
                'n_occurrences': len(outcomes), 'win_rate': 0.0,
                'wilson_lower': round(lo, 4),
                'lift_vs_baseline': None, 'is_active': 0,
            })
        for cond_json, filas_bin in self._generar_bins_bypass(
                outcomes, feature_keys=feas, bins_def=bins):
            n = len(filas_bin)
            if n < min_samples:
                continue
            exitos = sum(1 for o in filas_bin if _es_exito(o))
            wr = exitos / n
            lo, hi = _wilson(exitos, n)
            lift = wr / p_base if p_base > 0 else 0.0

            if lo > p_base * 1.2 and lift >= 1.5:
                accion = 'ALLOW'
            elif hi < p_base * 0.7:
                accion = 'BLOCK'
            else:
                continue
            candidatos.append({
                'tipo_entrada': 'NEUTRAL', 'accion': accion,
                'symbol': None, 'direction': 'NEUTRAL', 'regime': None,
                'condition_json': cond_json, 'score_bonus': 0,
                'n_occurrences': n, 'win_rate': round(wr, 4),
                'wilson_lower': round(lo, 4),
                'lift_vs_baseline': round(lift, 2),
                'is_active': 0,
            })

        if candidatos:
            await ldb.guardar_entry_rules_batch(candidatos)
        print(f"  [ENTRY-MINE] NEUTRAL: {len(candidatos)} reglas "
              f"(baseline={p_base:.3f})")
        return candidatos


    async def minar_breakouts(self, min_samples: int = 30) -> list:
        """F7.4: calibra que features predicen continuacion vs fakeout."""
        rows = await ldb.cargar_breakout_labels(horas=24 * 90)
        if len(rows) < min_samples * 2:
            print("  [ENTRY-MINE] BREAKOUT: sin labels suficientes")
            return []

        total_cont = sum(1 for r in rows if r.get('continuacion'))
        p_base = total_cont / len(rows)

        feas = ['er_15m', 'volume_ratio_15m', 'bb_width_pct_pct',
                'atr_ratio_1m_15m', 'roc_4v_pct']
        bins = {
            'er_15m': [0.2, 0.4, 0.5, 0.6],
            'volume_ratio_15m': [0.5, 1.0, 2.0],
            'bb_width_pct_pct': [20, 50, 80],
            'atr_ratio_1m_15m': [0.5, 1.0, 1.5],
            'roc_4v_pct': [-2.0, -1.0, 1.0, 2.0],
        }

        candidatos = []
        # F9.5-P2 (I94/I-F9.5-1): p_base=0 => una regla global BLOCK.
        if p_base == 0 and len(rows) >= min_samples:
            lo, _hi = _wilson(0, len(rows))
            candidatos.append({
                'tipo_entrada': 'BREAKOUT', 'accion': 'BLOCK',
                'symbol': None, 'direction': None, 'regime': None,
                'condition_json': '{}', 'score_bonus': 0,
                'n_occurrences': len(rows), 'win_rate': 0.0,
                'wilson_lower': round(lo, 4),
                'lift_vs_baseline': None, 'is_active': 0,
            })
        for cond_json, filas_bin in self._generar_bins_bypass(
                rows, feature_keys=feas, bins_def=bins):
            n = len(filas_bin)
            if n < min_samples:
                continue
            conts = sum(1 for r in filas_bin if r.get('continuacion'))
            wr = conts / n
            lo, hi = _wilson(conts, n)
            lift = wr / p_base if p_base > 0 else 0.0

            if lo > p_base * 1.2 and lift >= 1.5:
                accion = 'ALLOW'
            elif hi < p_base * 0.6:
                accion = 'BLOCK'
            else:
                continue
            candidatos.append({
                'tipo_entrada': 'BREAKOUT', 'accion': accion,
                'symbol': None, 'direction': None, 'regime': None,
                'condition_json': cond_json, 'score_bonus': 0,
                'n_occurrences': n, 'win_rate': round(wr, 4),
                'wilson_lower': round(lo, 4),
                'lift_vs_baseline': round(lift, 2),
                'is_active': 0,
            })

        if candidatos:
            await ldb.guardar_entry_rules_batch(candidatos)
        print(f"  [ENTRY-MINE] BREAKOUT: {len(candidatos)} reglas "
              f"(baseline={p_base:.3f})")
        return candidatos


class EntryRuleEngine:
    """
    F8.1: evalua entry_rules activas contra el contexto de features.

    Cache: (tipo_entrada, symbol|None, direction|None, regime|None) -> [rules]

    I95 Ruta A: lookup con fallback a None en las 3 dimensiones. Las reglas
    minadas por F7 son globales en symbol y, para NEUTRAL/BREAKOUT, tambien
    en direction/regime (None); una key exacta jamas matchearia.

    I96 Ruta A: FIRE usa el regimen 5-estado (regime_confirmado) porque asi
    lo persiste FireOutcomeImporter en fire_labels.regime.

    I100 Ruta A: precedencia determinista BLOCK > REQUIRE_SCORE > ALLOW
    (coherente con I93 de F9), independientemente del orden de insercion.

    D-F8-1: cache vacia = sin reglas -> evaluar devuelve (False, "", 0)
    (default permisivo; NO bloquear).
    """

    _PRIO_ACCION = {'BLOCK': 0, 'REQUIRE_SCORE': 1, 'ALLOW': 2}

    def __init__(self):
        self._cache: dict = {}

    def cargar(self, reglas: list):
        """Carga reglas (de cargar_entry_rules_activas) en cache RAM."""
        cache = defaultdict(list)
        for r in reglas or []:
            if not r.get('is_active'):
                continue
            key = (r.get('tipo_entrada'), r.get('symbol'),
                   r.get('direction'), r.get('regime'))
            cache[key].append(r)
        self._cache = dict(cache)

    def _candidatas(self, tipo: str, symbol: str, direction: str,
                    regime: str) -> list:
        """I95: reglas de la key exacta + fallback a None en las 3 dims."""
        reglas = []
        vistos = set()
        for sym in (symbol, None):
            for d in (direction, None):
                for reg in (regime, None):
                    key = (tipo, sym, d, reg)
                    if key in vistos:
                        continue
                    vistos.add(key)
                    reglas.extend(self._cache.get(key, []))
        reglas.sort(key=lambda r: self._PRIO_ACCION.get(
            r.get('accion'), 9))
        return reglas

    def evaluar(self, tipo: str, symbol: str, direction: str,
                regime: str, context: dict, score_actual: int = 0):
        """Retorna (block: bool, motivo: str, score_delta: int)."""
        if not self._cache:
            return False, "", 0
        for r in self._candidatas(tipo, symbol, direction, regime):
            if not self._match_condition(r.get('condition_json', '{}'),
                                         context or {}):
                continue
            accion = r.get('accion')
            if accion == 'BLOCK':
                return True, (f"entry_rule_{tipo}: "
                              f"{r.get('condition_json')}"), 0
            if accion == 'REQUIRE_SCORE':
                if (score_actual or 0) < 70:
                    return True, (f"score {score_actual} insuficiente "
                                  f"(REQUIRE_SCORE)"), 0
            if accion == 'ALLOW':
                return False, "", int(r.get('score_bonus') or 0)
        return False, "", 0

    @staticmethod
    def _match_condition(condition_json: str, context: dict) -> bool:
        """I98 Ruta A: mismo contrato que _match_bypass_condition.

        Anidado {"adx_15m": {"_min": 25, "_max": 50}} y plano
        {"adx_15m_min": 25}; feature ausente -> no matchea (conservador).
        F9.5-P1: delega en _match_condition_json (contrato unico).
        """
        return _match_condition_json(condition_json, context)


# ════════════════════════════════════════════════════════════════════════════
# P2 · ProfilePublisher — perfiles por moneda, cache TTL
# ════════════════════════════════════════════════════════════════════════════
class ProfilePublisher:
    def __init__(self, ttl_seg: int = 600):
        self.ttl = ttl_seg
        self._cache: dict = {}

    async def publicar(self, symbol: str, perfil: dict):
        generado = _utc_iso()
        await ldb.publicar_perfil(symbol, perfil, generado)
        self._cache[symbol] = (time.time(), {'perfil': perfil, 'generado_utc': generado})

    async def get_perfil(self, symbol: str):
        hit = self._cache.get(symbol)
        if hit and (time.time() - hit[0]) < self.ttl:
            return hit[1]
        data = await ldb.cargar_perfil(symbol)
        if data:
            self._cache[symbol] = (time.time(), data)
        return data

    def invalidar(self, symbol: str = None):
        if symbol:
            self._cache.pop(symbol, None)
        else:
            self._cache.clear()

    @staticmethod
    def construir_perfil(symbol: str, patterns: list,
                         base_rates_reales: dict = None) -> dict:
        """Consolida patrones ACTIVE/STABLE por régimen en estructura runtime."""
        por_regimen = defaultdict(lambda: {'patrones': [], 'sugerencias': []})
        base_rates = defaultdict(float)
        for p in patterns:
            if p.get('status') not in ('ACTIVE', 'STABLE'):
                continue
            entrada = {
                'feature': p['feature'], 'bucket': p['bucket'],
                'rango_valor': p.get('rango_valor'),
                'label_objetivo': p['label_objetivo'],
                'lift': p['lift'], 'lift_lower': p.get('lift_lower'),
                'p_local': p['p_local'], 'p_baseline': p['p_baseline'],
                'n': p['n'], 'capa': p.get('capa'), 'status': p.get('status'),
            }
            por_regimen[p['regime']]['patrones'].append(entrada)
            sug = (f"{p['feature']} {p['bucket']} → {p['label_objetivo']} "
                   f"(lift {p['lift']}x, n={p['n']})")
            por_regimen[p['regime']]['sugerencias'].append(sug)

        for reg, data in por_regimen.items():
            data['patrones'].sort(key=lambda x: -(x['lift'] or 0))
            data['sugerencias'] = data['sugerencias'][:10]
            for lab in LABEL_OBJETIVOS:
                ps = [p['p_baseline'] for p in data['patrones']
                      if p['label_objetivo'] == lab]
                if ps:
                    base_rates[f"{reg}|{lab}"] = round(sum(ps) / len(ps), 4)

        # F3.7: Sobrescribir con base_rates reales si se proporcionan
        if base_rates_reales:
            for key, val in base_rates_reales.items():
                base_rates[key] = val

        return {
            'symbol': symbol,
            'generado_utc': _utc_iso(),
            'model_version': MODEL_VERSION,
            'base_rates': dict(base_rates),
            'por_regimen': {k: dict(v) for k, v in por_regimen.items()},
        }


# ═══════════════════════════════════════════════════════════════════════════
# P3 · RegimeTransitionTracker
# ═══════════════════════════════════════════════════════════════════════════
class RegimeTransitionTracker:
    def __init__(self):
        self._prev_features: dict = {}
        self._modelo: list = []        # patrones de transición (RAM)

    def detect_and_log(self, symbol: str, fila: dict, transicion: tuple):
        """Acumula transiciones en RAM (flush batch desde el loop de background)."""
        from_reg, to_reg, dur_min = transicion
        prev = self._prev_features.get(symbol, {})
        fila_rt = {
            'symbol': symbol,
            'timestamp_15m': fila['timestamp_15m'],
            'from_regime': from_reg,
            'to_regime': to_reg,
            'adx_15m': fila.get('adx_15m'),
            'adx_slope_3v': fila.get('adx_slope_3v'),
            'mfm_sma5': fila.get('mfm_sma5'),
            'mfm_flip': 1 if (prev.get('mfm_sma5') is not None and fila.get('mfm_sma5') is not None
                              and prev['mfm_sma5'] * fila['mfm_sma5'] < 0) else 0,
            'volume_ratio': fila.get('volume_ratio'),
            'rsi_15m': fila.get('rsi_15m'),
            'atr_pct_15m': fila.get('atr_pct_15m'),
            'precio_antes': prev.get('price'),
            'precio_despues': fila.get('price'),
            'duracion_regimen_previo_min': dur_min,
            'fue_transicion_real': None,
            'tiempo_confirmacion_min': None,
        }
        return fila_rt

    def actualizar_previo(self, symbol: str, fila: dict):
        self._prev_features[symbol] = fila

    async def validar_transiciones_maduras(self, minutos_confirmacion: int = 120):
        """
        Valida post-hoc: si el régimen nuevo persistió >= minutos_confirmacion,
        la transición fue real. Usa feature_snapshots (regime_confirmado).
        """
        pendientes = await ldb.cargar_transiciones_pendientes(
            _now_ms() - minutos_confirmacion * 60_000)
        hechas = 0
        for t in pendientes:
            ts_val = int(t['timestamp_15m']) + minutos_confirmacion * 60_000
            filas = await ldb.cargar_velas_mirror(t['symbol'], ts_val - 60_000, ts_val + 60_000)
            persistio = bool(filas)   # si hay velas posteriores, el régimen nuevo siguió
            await ldb.marcar_transicion_real(t['id'], persistio, minutos_confirmacion)
            hechas += 1
        return hechas


# ═══════════════════════════════════════════════════════════════════════════
# P4 · ExitOutcomeLabeler — trayectorias MFE/MAE + trend-end labels
# ═══════════════════════════════════════════════════════════════════════════
class ExitOutcomeLabeler:
    """
    Tracking 100% en RAM (corrección C-2: el executor no debe esperar I/O).
    La persistencia se hace por lotes desde el loop de background.
    """

    def __init__(self, fee_pct: float = 0.05):
        self.fee_pct = fee_pct
        self._trayectorias: dict = {}
        self._lock = threading.Lock()
        self._pending_exits: list = []

    # ── API síncrona para el executor ─────────────────────────────────────
    def registrar_entrada(self, posicion_id: str, symbol: str, direccion: str,
                          precio: float, qty: float = 0.0, grid_id: int = None,
                          tipo: str = 'REAL', regime_entrada: str = None):
        with self._lock:
            self._trayectorias[posicion_id] = {
                'posicion_id': posicion_id, 'symbol': symbol, 'grid_id': grid_id,
                'tipo': tipo, 'direccion': direccion,
                'timestamp_entrada': _now_ms(), 'precio_entrada': float(precio),
                'qty': float(qty) if qty else None,
                'mfe_pct': 0.0, 'mae_pct': 0.0, 'mfe_minuto': 0, 'mae_minuto': 0,
                'peak_price': float(precio),
                'regime_entrada': regime_entrada,
            }

    def track_position_trajectory(self, posicion_id: str, symbol: str = None,
                                  precio: float = None, **kwargs):
        if precio is None:
            return
        with self._lock:
            t = self._trayectorias.get(posicion_id)
            if not t:
                return
            p0 = t['precio_entrada']
            if t['direccion'] == 'LONG':
                fav = (precio - p0) / p0 * 100.0
                adv = (p0 - precio) / p0 * 100.0
            else:
                fav = (p0 - precio) / p0 * 100.0
                adv = (precio - p0) / p0 * 100.0
            mins = int((_now_ms() - t['timestamp_entrada']) / 60_000)
            if fav > t['mfe_pct']:
                t['mfe_pct'] = fav
                t['mfe_minuto'] = mins
                t['peak_price'] = float(precio)
            if adv > t['mae_pct']:
                t['mae_pct'] = adv
                t['mae_minuto'] = mins

    def trayectoria(self, posicion_id: str):
        with self._lock:
            t = self._trayectorias.get(posicion_id)
            return dict(t) if t else None

    def registrar_salida(self, posicion_id: str, precio_salida: float,
                         razon: str = 'DESCONOCIDA', fee_pct: float = None):
        with self._lock:
            t = self._trayectorias.pop(posicion_id, None)
        if not t:
            return None
        p0 = t['precio_entrada']
        if t['direccion'] == 'LONG':
            pnl_pct = (precio_salida - p0) / p0 * 100.0
        else:
            pnl_pct = (p0 - precio_salida) / p0 * 100.0
        fees = (fee_pct if fee_pct is not None else 2 * self.fee_pct)
        pnl_neto = pnl_pct - fees
        mfe = max(t['mfe_pct'], 0.0)
        capturado = (pnl_pct / mfe * 100.0) if mfe > 0.01 else None
        fila = {
            **{k: t[k] for k in ('posicion_id', 'symbol', 'grid_id', 'tipo',
                                 'direccion', 'timestamp_entrada', 'precio_entrada',
                                 'qty', 'mfe_pct', 'mfe_minuto', 'mae_pct',
                                 'mae_minuto', 'regime_entrada')},
            'timestamp_salida': _now_ms(),
            'precio_salida': float(precio_salida),
            'pnl_pct': round(pnl_pct, 4),
            'pnl_usdt': round((pnl_pct / 100.0) * p0 * (t['qty'] or 0), 4) if t.get('qty') else None,
            'fees_pct': fees,
            'pnl_neto_pct': round(pnl_neto, 4),
            'pnl_neto_usdt': round((pnl_neto / 100.0) * p0 * (t['qty'] or 0), 4) if t.get('qty') else None,
            'capturado_pct_de_mfe': round(capturado, 2) if capturado is not None else None,
            'left_on_table_pct': round(mfe - pnl_pct, 4),
            'razon_salida': razon,
            'regime_salida': None,
        }
        with self._lock:
            self._pending_exits.append(fila)
        return fila

    def descartar_trayectoria(self, posicion_id: str) -> bool:
        """F12.8 — B22: descarta una trayectoria SIN persistir un exit label.

        Se usa cuando el cierre ocurrió a un precio desconocido (precio 0):
        registrar_salida fabricaría un pnl del -100% y contaminaría F14/F15.
        """
        with self._lock:
            return self._trayectorias.pop(posicion_id, None) is not None

    def drenar_exits(self) -> list:
        with self._lock:
            filas, self._pending_exits = self._pending_exits, []
        return filas

    # ── trend-end labels (P4) ─────────────────────────────────────────────
    def etiquetar_trend_end(self, snap: dict, velas: list) -> Optional[dict]:
        """
        Label: ¿revirtió >= umbral (1.5·ATR) en contra de la tendencia del
        régimen en las próximas 2h? (corrección §3B: umbral ATR-normalizado).
        """
        ts = int(snap['timestamp_15m'])
        price = float(snap['price'])
        regime = snap.get('regime_confirmado') or snap.get('regime') or 'UNKNOWN'
        if regime not in ('TREND_UP', 'TREND_DOWN'):
            return None
        u = snap.get('atr_pct_15m') or 0.5
        umbral = 1.5 * u

        futuras = [v for v in velas
                   if ts < v['timestamp'] <= ts + 2 * 3600_000]
        if len(futuras) < 2:
            return None

        magnitud, minutos = 0.0, None
        for i, v in enumerate(futuras, start=1):
            if regime == 'TREND_UP':
                mag = (price - float(v['low'])) / price * 100.0
            else:
                mag = (float(v['high']) - price) / price * 100.0
            magnitud = max(magnitud, mag)
            if minutos is None and mag >= umbral:
                minutos = i * 15

        return {
            'symbol': snap['symbol'],
            'timestamp_15m': ts,
            'regime_actual': regime,
            'adx_slope_3v': snap.get('adx_slope_3v'),
            'mfm_flip': None,
            'volume_ratio': snap.get('volume_ratio'),
            'rsi_divergence': bool(snap.get('rsi_divergence')),
            'distancia_ema50_pct': snap.get('price_rel_ema50_pct'),
            'atr_pct_15m': snap.get('atr_pct_15m'),
            'revirtio_2h': bool(minutos is not None),
            'magnitud_reversion_pct': round(magnitud, 4),
            'minutos_hasta_reversion': minutos,
            'umbral_reversion_pct': round(umbral, 4),
            'tenia_posicion_abierta': False,
            'direccion_posicion': None,
        }


# ═══════════════════════════════════════════════════════════════════════════
# TrendEndModel — P(reversión inminente) desde trend_end_labels
# ═══════════════════════════════════════════════════════════════════════════
class TrendEndModel:
    """
    Mini-modelo interpretable por quintiles (mismo espíritu que PatternLearner).
    Guarda los cortes de quintil en RAM para asignar el bucket exacto del valor
    entrante. Probabilidad vía log-odds aditivas suavizadas; fallback a base rate.
    """

    def __init__(self, half_life_dias: float = 125.0):
        self.half_life_dias = half_life_dias
        self._buckets: dict = {}      # (symbol, feature, bucket) -> (k, n, p)
        self._cortes: dict = {}       # (symbol, feature) -> [4 cortes]
        self._base: dict = {}         # symbol -> P(reversion)

    def entrenar(self, symbol: str, rows: list):
        if not rows:
            return
        ahora = _now_ms()
        datos = []
        for r in rows:
            edad = max(0.0, (ahora - int(r['timestamp_15m'])) / 86400_000.0)
            datos.append({**r, '_w': 0.5 ** (edad / self.half_life_dias)})

        W = sum(d['_w'] for d in datos) or 1.0
        K = sum(d['_w'] for d in datos if d.get('revirtio_2h'))
        self._base[symbol] = K / W if W else 0.5

        buckets = {}
        for feature in TREND_END_FEATURES:
            filas = [d for d in datos if d.get(feature) is not None]
            if len(filas) < 30:
                continue
            vals = [float(d[feature]) for d in filas]
            pesos = [d['_w'] for d in filas]
            cortes = PatternLearner._quintiles_ponderados(vals, pesos)
            self._cortes[(symbol, feature)] = cortes
            for d in filas:
                b = PatternLearner._bucket(float(d[feature]), cortes)
                key = (symbol, feature, b)
                k, n = buckets.get(key, (0.0, 0.0))
                w = d['_w']
                buckets[key] = (k + (w if d.get('revirtio_2h') else 0.0), n + w)
        self._buckets = {k: (kk, nn, kk / nn if nn else 0.0)
                         for k, (kk, nn) in buckets.items()}

    def prob_reversion(self, symbol: str, features: dict) -> float:
        base = self._base.get(symbol, 0.5)
        ajustes = []
        for feature in TREND_END_FEATURES:
            v = (features or {}).get(feature)
            if v is None:
                continue
            cortes = self._cortes.get((symbol, feature))
            if not cortes:
                continue
            bucket = PatternLearner._bucket(float(v), cortes)
            data = self._buckets.get((symbol, feature, bucket))
            if not data or data[1] < 10:
                continue
            p_b = _clamp(data[2], 0.02, 0.98)
            ajustes.append(math.log(p_b / (1 - p_b))
                           - math.log(max(1e-3, base) / max(1e-3, 1 - base)))
        if not ajustes:
            return base
        logit = math.log(max(1e-3, base) / max(1e-3, 1 - base)) \
            + sum(ajustes) / len(ajustes) * 0.5      # suavizado conservador
        return 1.0 / (1.0 + math.exp(-logit))


# ═══════════════════════════════════════════════════════════════════════════
# P5 · ExitPolicyEngine — política dinámica de salida (neto de fees)
# ═══════════════════════════════════════════════════════════════════════════
class ExitPolicyEngine:
    """
    Reglas (montos netos de fees, corrección §3C):

        prob_reversion > 0.60 y ganancia_neta > 0.05%  → CERRAR_AHORA
        prob_reversion > 0.40 y ganancia_neta > 0.15%  → TRAILING
                                                        (bloquea 70% de la ganancia)
        resto                                          → MANTENER (TP fijo sigue)

    En SHADOW solo se loggea (predictions_log) — nunca se actúa.
    """

    def __init__(self, trend_model: TrendEndModel, fee_pct: float = 0.05):
        self.trend_model = trend_model
        self.fee_pct = fee_pct
        self._prob_cache: dict = {}
        self._cache_lock = threading.Lock()

    def compute_exit_policy(self, symbol: str, posicion_id: str,
                            precio_actual: float, trayectoria: dict,
                            features: dict = None) -> dict:
        # Prob de reversión cacheada por vela 15m (corrección C-2: sin I/O)
        ts15 = (_now_ms() // 900_000) * 900_000
        key = (symbol, ts15)
        with self._cache_lock:
            prob = self._prob_cache.get(key)
        if prob is None:
            prob = self.trend_model.prob_reversion(symbol, features or {})
            with self._cache_lock:
                self._prob_cache[key] = prob

        if not trayectoria:
            return {'accion': 'MANTENER', 'prob_reversion': prob,
                    'trailing_stop': None, 'confianza': 0.0}

        p0 = trayectoria['precio_entrada']
        direccion = trayectoria['direccion']
        if direccion == 'LONG':
            bruto = (precio_actual - p0) / p0 * 100.0
        else:
            bruto = (p0 - precio_actual) / p0 * 100.0
        ganancia_neta = bruto - 2 * self.fee_pct

        if prob > 0.60 and ganancia_neta > 0.05:
            return {'accion': 'CERRAR_AHORA', 'prob_reversion': prob,
                    'trailing_stop': None, 'confianza': prob,
                    'ganancia_neta_pct': ganancia_neta}
        if prob > 0.40 and ganancia_neta > 0.15:
            trailing = round(max(0.10, ganancia_neta * 0.30), 4)
            return {'accion': 'TRAILING', 'prob_reversion': prob,
                    'trailing_stop': trailing, 'confianza': prob,
                    'ganancia_neta_pct': ganancia_neta}
        return {'accion': 'MANTENER', 'prob_reversion': prob,
                'trailing_stop': None, 'confianza': prob,
                'ganancia_neta_pct': ganancia_neta}


# ═══════════════════════════════════════════════════════════════════════════
# ANEXO A §5 · DriftDetector — PSI por feature (informativo, sin auto-acción)
# ═══════════════════════════════════════════════════════════════════════════
class DriftDetector:
    """
    Population Stability Index por feature entre distribución de referencia
    (90 días) y distribución reciente (7 días). Implementación stdlib
    (el anexo usa numpy; no hace falta para 10 bins).

        PSI < 0.10        → sin drift
        0.10 <= PSI < 0.20 → drift moderado (log)
        PSI >= 0.20        → drift significativo (alerta, NUNCA auto-acción)
    """

    FEATURES_CLAVE = (
        'rsi_15m', 'adx_15m', 'atr_pct_15m',
        'mfm_sma5', 'volume_ratio', 'price_rel_ema50_pct',
    )
    BINS = 10

    async def detectar(self, symbol: str) -> dict:
        from config import CONFIG
        umbral = getattr(CONFIG, 'learning_drift_psi_threshold', 0.20)
        ref = await ldb.cargar_features_ventana(symbol, dias=90, features=self.FEATURES_CLAVE)
        reciente = await ldb.cargar_features_ventana(symbol, dias=7, features=self.FEATURES_CLAVE)

        if len(ref) < 200 or len(reciente) < 50:
            return {'symbol': symbol, 'status': 'insuficiente_datos',
                    'psi_por_feature': {}, 'features_con_drift': []}

        resultado = {}
        for feat in self.FEATURES_CLAVE:
            vals_ref = [float(f[feat]) for f in ref if f.get(feat) is not None]
            vals_rec = [float(f[feat]) for f in reciente if f.get(feat) is not None]
            if len(vals_ref) < 100 or len(vals_rec) < 30:
                continue
            resultado[feat] = round(self._calcular_psi(vals_ref, vals_rec), 4)

        alertas = [f for f, psi in resultado.items() if psi >= umbral]
        return {
            'symbol': symbol,
            'psi_por_feature': resultado,
            'features_con_drift': alertas,
            'status': 'ALERTA' if alertas else 'OK',
        }

    @classmethod
    def _calcular_psi(cls, ref: list, act: list) -> float:
        import bisect
        s = sorted(ref)
        n = len(s)
        cortes = [s[min(n - 1, int(n * q / cls.BINS))] for q in range(1, cls.BINS)]

        def _hist(vals):
            h = [0] * cls.BINS
            for v in vals:
                h[bisect.bisect_right(cortes, v)] += 1
            return h

        h_ref, h_act = _hist(ref), _hist(act)
        n_ref, n_act = max(1, len(ref)), max(1, len(act))
        psi = 0.0
        for i in range(cls.BINS):
            p_r = max(h_ref[i] / n_ref, 1e-6)
            p_a = max(h_act[i] / n_act, 1e-6)
            psi += (p_a - p_r) * math.log(p_a / p_r)
        return float(psi)


# ═══════════════════════════════════════════════════════════════════════════
# LearningEngine — fachada + loop de background + serving
# ═══════════════════════════════════════════════════════════════════════════
def _parse_iso_to_ms(valor) -> Optional[int]:
    """F6.3 (I11): ISO8601 -> epoch_ms. None si invalido."""
    if not valor:
        return None
    try:
        dt = datetime.fromisoformat(str(valor))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return None


_TIPOS_RECHAZO_VALIDOS = {
    'MFM_BAJO', 'RSI_EXTREMO', 'ADX_EXTREMO', 'ATR_COMPRIMIDO',
    'VOLUMEN_BAJO', 'MACD_EXPLOSIVO', 'COMPRESION_SQUEEZE', 'EXPANSION_ATR',
    'STEP_PCT_BAJO', 'QTY_INSUFICIENTE', 'NEUTRAL_CONVICCION', 'OTRO',
}
_TIPO_RECHAZO_PREFIJOS = (
    ('SQUEEZE', 'COMPRESION_SQUEEZE'),
    ('EXPANSION', 'EXPANSION_ATR'),
    ('MFM contradictorio', 'MFM_BAJO'),
    ('RSI', 'RSI_EXTREMO'),
    ('ADX', 'ADX_EXTREMO'),
    ('ATR', 'ATR_COMPRIMIDO'),
    ('Volumen bajo', 'VOLUMEN_BAJO'),
    ('MACD', 'MACD_EXPLOSIVO'),
    ('step_pct', 'STEP_PCT_BAJO'),
    ('Qty', 'QTY_INSUFICIENTE'),
)


def _normalizar_tipo_rechazo(tipo) -> str:
    """I68: texto libre -> codigo limpio (para mineria F0.1/F7)."""
    if not tipo:
        return 'OTRO'
    t = str(tipo)
    if t in _TIPOS_RECHAZO_VALIDOS:
        return t
    tl = t.lower()
    for pref, code in _TIPO_RECHAZO_PREFIJOS:
        if pref.lower() in tl:
            return code
    return 'OTRO'


class FireOutcomeImporter:
    """F6.3: MySQL auditoria_eventos FIRE -> SQLite fire_labels.

    I69/I24: SOLO importa FIREs con grid real en grid_ejecuciones
    (descarta los 'fantasma' que el executor rechazo).
    """

    def __init__(self, le, madurez_ms: int = 4 * 3600_000):
        self.le = le
        self.madurez_ms = madurez_ms
        self._importados = set()
        self._last_run = 0.0

    def _construir_fila(self, fire, muestras, grids, snap, niveles):
        """I11: ret/mfe/mae/grid desde muestras + grid + niveles."""
        direction = fire.get('direccion')
        try:
            precio = float(fire.get('precio') or 0)
        except Exception:
            return None
        if precio <= 0 or direction not in ('LONG', 'SHORT'):
            return None
        ts_ms = _parse_iso_to_ms(fire.get('timestamp_utc'))
        if not ts_ms:
            return None
        serie = []
        for m in muestras:
            p = m.get('precio')
            if p is None:
                continue
            mins = m.get('minutos_desde_disparo')
            serie.append((float(mins or 0), float(p)))
        if not serie:
            return None
        serie.sort(key=lambda x: x[0])

        def _precio_en(minutos_obj):
            dentro = [p for (mm, p) in serie if mm <= minutos_obj]
            return dentro[-1] if dentro else None

        p2 = _precio_en(120)
        p4 = _precio_en(240)
        sgn = 1.0 if direction == 'LONG' else -1.0
        fee_total_pct = 2.0 * float(getattr(self.le, 'fee_pct', 0.05))

        def _ret(p):
            if p is None:
                return None
            return sgn * (p - precio) / precio * 100.0 - fee_total_pct

        ret2 = _ret(p2)
        ret4 = _ret(p4)
        vals2 = [p for (mm, p) in serie if mm <= 120]
        if not vals2:
            return None
        if direction == 'LONG':
            mfe = (max(vals2) - precio) / precio * 100.0
            mae = (precio - min(vals2)) / precio * 100.0
        else:
            mfe = (precio - min(vals2)) / precio * 100.0
            mae = (max(vals2) - precio) / precio * 100.0
        mfe = max(0.0, mfe)
        mae = max(0.0, mae)
        atr_pct = (snap or {}).get('atr_pct_15m') or 0.5
        _mult = getattr(self.le.cfg, 'learning_atr_significance_mult', 1.5)
        grid = grids[0] if grids else {}
        rt = 0
        touched = 0
        for n in (niveles or []):
            try:
                v = int(n.get('roundtrips') or 0)
            except Exception:
                v = 0
            rt += v
            if v > 0:
                touched += 1
        wick = ((snap or {}).get('wick_upper_pct_1m') if direction == 'SHORT'
                else (snap or {}).get('wick_lower_pct_1m'))
        return {
            'fire_evento_id': fire.get('id'),
            'snapshot_id': (snap or {}).get('id'),
            'symbol': fire.get('symbol'),
            'timestamp_fire': ts_ms,
            'direction': direction,
            'regime': (snap or {}).get('regime_confirmado'),
            'score_macro': fire.get('score'),
            'adx_15m': (snap or {}).get('adx_15m'),
            'rsi_15m': (snap or {}).get('rsi_15m'),
            'mfm_15m': (snap or {}).get('mfm_15m'),
            'atr_pct_15m': (snap or {}).get('atr_pct_15m'),
            'er_15m': (snap or {}).get('er_15m'),
            'bb_width_pct_pct': (snap or {}).get('bb_width_pct_pct'),
            'pct_b': (snap or {}).get('pct_b'),
            'atr_ratio_1m_15m': (snap or {}).get('atr_ratio_1m_15m'),
            'roc_4v_pct': (snap or {}).get('roc_4v_pct'),
            'ema200_dist_pct': (snap or {}).get('price_rel_ema200_pct'),
            'volume_ratio': (snap or {}).get('volume_ratio'),
            'rsi_7_1m': (snap or {}).get('rsi_7_1m'),
            'wick_pct_1m': wick,
            'body_dir_1m': (snap or {}).get('body_direction_1m'),
            'precio_entrada': precio,
            'precio_salida_2h': p2,
            'precio_salida_4h': p4,
            'ret_neto_2h_pct': round(ret2, 4) if ret2 is not None else None,
            'ret_neto_4h_pct': round(ret4, 4) if ret4 is not None else None,
            'mfe_2h_pct': round(mfe, 4),
            'mae_2h_pct': round(mae, 4),
            'grid_levels_touched': touched,
            'grid_roundtrips': rt,
            'grid_pnl_usdt': grid.get('pnl_real'),
            'rentable_neto_2h': 1 if (ret2 or 0) > 0 else 0,
            'rentable_neto_4h': 1 if (ret4 or 0) > 0 else 0,
            'significativo_katr': 1 if mfe >= atr_pct * _mult else 0,
            'feature_schema_version': 'v1.1',
        }

    async def run(self, ahora: float):
        """F6.3: importa (cada 15 min) FIREs maduros con grid real."""
        if ahora - self._last_run < 900:
            return 0
        self._last_run = ahora
        filas = []
        try:
            hoy = now_local().strftime("%Y-%m-%d")
            ayer = (now_local() - timedelta(days=1)).strftime("%Y-%m-%d")
            for fecha in (hoy, ayer):
                eventos = await cargar_eventos_dia(fecha)
                for fire in eventos:
                    if (fire.get('tipo') or '') != 'FIRE':
                        continue
                    fid = fire.get('id')
                    if fid in self._importados:
                        continue
                    ts_ms = _parse_iso_to_ms(fire.get('timestamp_utc'))
                    if not ts_ms:
                        self._importados.add(fid)
                        continue
                    if (ahora * 1000.0) - ts_ms < self.madurez_ms:
                        continue
                    symbol = fire.get('symbol')
                    grids = await cargar_grid_ejecuciones_por_ventana(
                        symbol, ts_ms / 1000.0)
                    if not grids:
                        # I69/I24: FIRE fantasma (sin grid real) -> descartar
                        self._importados.add(fid)
                        continue
                    muestras = await cargar_muestras_post_evento(fid)
                    if not muestras:
                        self._importados.add(fid)
                        continue
                    snap = await ldb.cargar_snapshot_cercano(symbol, ts_ms)
                    niveles = await cargar_niveles_grid(grids[0].get('id'))
                    fila = self._construir_fila(fire, muestras, grids, snap, niveles)
                    if fila:
                        filas.append(fila)
                    self._importados.add(fid)
            if filas:
                n = await ldb.guardar_fire_labels_batch(filas)
                print(f"  [FIRE-IMPORTER] {n} fire_labels importados")
            return len(filas)
        except Exception as e:
            print(f"  [FIRE-IMPORTER] Error: {e}")
            return 0


class BreakoutOutcomeLabeler:
    """F6.4: etiqueta rupturas 15m (continuacion vs fakeout) -> breakout_labels."""

    def __init__(self, atr_significance_mult: float = 2.0,
                 horas_atras: int = 24 * 7, madurez_ms: int = 150 * 60_000,
                 fee_pct: float = 0.05):
        self.mult = atr_significance_mult
        # F12.2-bis (plan v7) — B3: fee ida/vuelta (%) para el umbral NETO.
        self.fee_total_pct = 2.0 * float(fee_pct)
        self.horas_atras = horas_atras
        self.madurez_ms = madurez_ms
        self._last_run = 0.0

    def etiquetar(self, snap, velas_15m, nivel_roto, direction):
        ts = int(snap.get('timestamp_15m') or 0)
        atr_pct = snap.get('atr_pct_15m') or 0.5
        # F12.2-bis (plan v7) — B3: continuación NETA de fees (mismo patrón que
        # FireOutcomeLabeler, learning_engine.py:2042). El MFE bruto debe cubrir
        # k·ATR + fees ida/vuelta para contar como continuación rentable.
        umbral_mfe = atr_pct * self.mult + self.fee_total_pct
        margen_inval = atr_pct * 0.5
        inval = (nivel_roto + margen_inval if direction == 'SHORT'
                 else nivel_roto - margen_inval)
        futuras = [v for v in velas_15m
                   if ts < int(v.get('timestamp') or 0) <= ts + 2 * 3600_000]
        if len(futuras) < 4:
            return None
        precio0 = float(snap.get('price') or 0)
        if precio0 <= 0:
            return None
        # F12.3 (plan v7) - B4: retorno NETO a 2h (horizonte real del labeler:
        # madurez 150 min + velas hasta ts+2h). Ultimo close <=2h, igual que
        # fire_labels; se descuenta el fee ida/vuelta.
        cierre_2h = None
        for v in futuras:
            try:
                c = float(v.get('close'))
            except (TypeError, ValueError):
                continue
            if c > 0:
                cierre_2h = c
        if cierre_2h is None:
            return None
        sgn = 1.0 if direction == 'LONG' else -1.0
        ret_neto_2h = sgn * (cierre_2h - precio0) / precio0 * 100.0 - self.fee_total_pct
        mfe = mae = 0.0
        minuto_cont = None
        invalido = False
        for idx, v in enumerate(futuras, start=1):
            hi = float(v.get('high') or 0)
            lo = float(v.get('low') or 0)
            if direction == 'SHORT':
                mfe = max(mfe, (precio0 - lo) / precio0 * 100.0)
                mae = max(mae, (hi - precio0) / precio0 * 100.0)
                if hi > inval:
                    invalido = True
                    break
            else:
                mfe = max(mfe, (hi - precio0) / precio0 * 100.0)
                mae = max(mae, (precio0 - lo) / precio0 * 100.0)
                if lo < inval:
                    invalido = True
                    break
            if mfe >= umbral_mfe and minuto_cont is None:
                minuto_cont = idx * 15
        continuacion = (minuto_cont is not None and not invalido)
        return {
            'symbol': snap.get('symbol'),
            'timestamp_15m': ts,
            'direction': direction,
            'regimen': snap.get('regime_confirmado'),
            'nivel_roto': float(nivel_roto),
            'donchian_high_20': snap.get('donchian_high_20'),
            'donchian_low_20': snap.get('donchian_low_20'),
            'er_15m': snap.get('er_15m'),
            'bb_width_pct_pct': snap.get('bb_width_pct_pct'),
            'pct_b': snap.get('pct_b'),
            'atr_ratio_1m_15m': snap.get('atr_ratio_1m_15m'),
            'roc_4v_pct': snap.get('roc_4v_pct'),
            'volume_ratio_1m': snap.get('volume_ratio'),
            'volume_ratio_15m': snap.get('volume_ratio'),
            'mfm_sma5': snap.get('mfm_sma5'),
            'vwap_24h': snap.get('vwap_24h'),
            'continuacion': 1 if continuacion else 0,
            'fakeout': 1 if (not continuacion and invalido) else 0,
            'mfe_pct_2h': round(mfe, 4),
            'mae_pct_2h': round(mae, 4),
            'ret_neto_2h_pct': round(ret_neto_2h, 4),
            'rentable_neto_2h': 1 if ret_neto_2h > 0 else 0,
            'minutos_continuacion': minuto_cont,
            'nivel_invalidacion': inval,
            'feature_schema_version': 'v1.2',
        }

    async def run(self, ahora: float):
        """F6.4: etiqueta candidatos maduros (cada hora)."""
        if ahora - self._last_run < 3600:
            return 0
        self._last_run = ahora
        filas = []
        try:
            cands = await ldb.cargar_snapshots_breakout_candidatos(
                horas=self.horas_atras,
                antes_de_ms=int(ahora * 1000.0) - self.madurez_ms)
            for snap in cands:
                reg = snap.get('regime_confirmado')
                if reg == 'TREND_UP':
                    direction = 'LONG'
                    nivel = snap.get('donchian_high_20')
                    broke = (nivel is not None
                             and float(snap.get('price') or 0) > float(nivel))
                elif reg in ('TREND_DOWN', 'PANIC'):
                    direction = 'SHORT'
                    nivel = snap.get('donchian_low_20')
                    broke = (nivel is not None
                             and float(snap.get('price') or 0) < float(nivel))
                else:
                    continue
                if not broke:
                    continue
                ts = int(snap.get('timestamp_15m') or 0)
                velas = await ldb.cargar_velas_mirror(
                    snap['symbol'], ts, ts + 2 * 3600_000)
                fila = self.etiquetar(snap, velas, nivel, direction)
                if fila:
                    filas.append(fila)
            if filas:
                n = await ldb.guardar_breakout_labels_batch(filas)
                print(f"  [BREAKOUT-LABELER] {n} breakout_labels")
            return len(filas)
        except Exception as e:
            print(f"  [BREAKOUT-LABELER] Error: {e}")
            return 0


class LearningEngine:
    """
    Punto único de integración:

        signals_v5  → engine.on_vela_15m(symbol)               (sync, RAM)
        signals_v5  → await engine.get_perfil(symbol)           (serving)
        signals_v5  → engine.compute_confidence(perfil, dir)    (refusal)
        executor    → engine.registrar_entrada(...)             (sync)
        executor    → engine.track_position_trajectory(...)     (sync)
        executor    → engine.registrar_salida(...)              (sync)
        executor    → engine.compute_exit_policy(...)           (sync)
        main.py     → engine.run() / engine.stop()              (background)
    """

    def __init__(self, signals, velas_loader: Callable = None,
                 fee_pct: float = None, half_life_dias: float = None,
                 learner_hora_local: int = 3, timezone_offset_horas: float = 0.0):
        from config import CONFIG
        self.signals = signals
        self.cfg = CONFIG
        self.fee_pct = fee_pct if fee_pct is not None else getattr(
            CONFIG, 'learning_fee_rate', 0.0005) * 100.0
        self.half_life = half_life_dias or getattr(
            CONFIG, 'learning_decay_half_life_dias', 125)

        self.regime_cls = RegimeClassifier(
            min_velas=getattr(CONFIG, 'learning_regime_min_velas', 4))
        self.collector = SnapshotCollector(signals, self.regime_cls)
        self.velas_loader = velas_loader or self._default_velas_loader
        self.labeler = OutcomeLabeler(self.velas_loader, fee_pct=self.fee_pct)
        self.pattern_learner = PatternLearner(
            half_life_dias=self.half_life,
            min_lift=getattr(CONFIG, 'learning_min_lift', 1.5),
            min_lift_lower=getattr(CONFIG, 'learning_min_lift_lower', 1.2),
            min_n=getattr(CONFIG, 'learning_min_n', 40),
            fdr_q=getattr(CONFIG, 'learning_fdr_q', 0.10))
        self.publisher = ProfilePublisher()
        self.transition_tracker = RegimeTransitionTracker()
        self.exit_labeler = ExitOutcomeLabeler(fee_pct=self.fee_pct)
        self.trend_model = TrendEndModel(half_life_dias=self.half_life)
        self.exit_policy = ExitPolicyEngine(self.trend_model, fee_pct=self.fee_pct)

        # ANEXO A §4/§5: guardrails financieros + drift detection
        from learning_guardrails import LearningGuardrails
        self.guardrails = LearningGuardrails(self)
        self.drift_detector = DriftDetector()
        self.notifier = None               # inyectado desde main.py

        # F1.6: NearMissOutcomeImporter (MySQL → SQLite)
        self.nmi_importer = self.NearMissOutcomeImporter(self)

        # F6.3/F6.4: importadores de labels FIRE / BREAKOUT
        self.fire_importer = FireOutcomeImporter(self)
        self.breakout_labeler = BreakoutOutcomeLabeler(
            atr_significance_mult=getattr(
                CONFIG, 'learning_atr_significance_mult', 1.5),
            fee_pct=self.fee_pct)   # F12.2-bis — B3: umbral neto de fees

        # F14.1-4: TrendDetector + EventLabeler + NegativeSampler
        self.event_pipeline = EventLearningPipeline(self)

        self.learner_hora_local = learner_hora_local
        self.tz_offset = timezone_offset_horas

        self._stop = threading.Event()
        # F10/B2/B4: flags manuales (archivos en el cwd del bot)
        self._flag_force_run = 'learning_force_run.flag'
        self._flag_revisar_guardrails = 'learning_revisar_guardrails.flag'
        self._task: Optional[asyncio.Task] = None
        self._pending_transiciones: list = []
        self._lock_t = threading.Lock()

        self._last_label_run = 0.0
        self._last_event_run = 0.0
        self._last_sync_velas = 0.0
        self._last_learner_run = 0.0
        self._last_transiciones_run = 0.0
        self._last_outcomes_run = 0.0
        self._last_guardrails_run = 0.0
        self._last_entry_rule_guard = 0.0   # F9.1: throttle 1/hora
        self._last_drift_run = 0.0
        self._last_nmi_import = 0.0     # F1.6: último run del importador
        self._drift_notificado: dict = {}   # symbol -> ts (anti-spam 24h)
        self._bypass_cache: dict = {}       # (symbol, direction, regime, rejected_filter) -> rule dict
        self._entry_rules_cache: dict = {}  # (tipo, symbol, direction, regime) -> [rules] (F7.5/F8)
        self.entry_engine = EntryRuleEngine()   # F8.1: serving de entry_rules

    # ── loader por defecto: database_v5 (MySQL del trading) ───────────────
    @staticmethod
    async def _default_velas_loader(symbol: str, tf: str, limit: int):
        from database_v5 import cargar_velas_historicas
        return await cargar_velas_historicas(symbol, tf, limit)

    # ═════════════════════════════════════════════════════════════════════
    # Hooks síncronos (hot loop)
    # ═════════════════════════════════════════════════════════════════════
    def on_vela_15m(self, symbol: str):
        """P1 — captura de snapshot. Sync, RAM-only (corrección C-4/C-2)."""
        self.collector.on_vela_15m(symbol)

    def registrar_entrada(self, posicion_id: str, symbol: str, direccion: str,
                          precio: float, **kw):
        self.exit_labeler.registrar_entrada(posicion_id, symbol, direccion,
                                            precio, **kw)

    def track_position_trajectory(self, posicion_id: str, symbol: str = None,
                                  precio: float = None, **kw):
        self.exit_labeler.track_position_trajectory(posicion_id, symbol=symbol,
                                                    precio=precio, **kw)

    def trayectoria(self, posicion_id: str):
        return self.exit_labeler.trayectoria(posicion_id)

    def registrar_salida(self, posicion_id: str, precio_salida: float,
                         razon: str = 'DESCONOCIDA', **kw):
        return self.exit_labeler.registrar_salida(posicion_id, precio_salida,
                                                  razon=razon, **kw)

    def descartar_trayectoria(self, posicion_id: str):
        """F12.8 — B22: descarta trayectoria de un cierre sin precio válido."""
        return self.exit_labeler.descartar_trayectoria(posicion_id)

    def compute_exit_policy(self, symbol: str, posicion_id: str,
                            precio_actual: float, features: dict = None) -> dict:
        tray = self.exit_labeler.trayectoria(posicion_id)
        return self.exit_policy.compute_exit_policy(symbol, posicion_id,
                                                    precio_actual, tray, features)

    # ═════════════════════════════════════════════════════════════════════
    # Serving (refusal-first)
    # ═════════════════════════════════════════════════════════════════════
    async def get_perfil(self, symbol: str):
        return await self.publisher.get_perfil(symbol)

    def compute_confidence(self, perfil_data: dict, direction: str,
                           features: dict = None) -> float:
        """
        P(rentable | dirección) combinando patrones ACTIVE/STABLE del régimen
        actual vía log-odds aditivas (conservador; calibración fina en Fase 9).
        Sin patrones → 0.5 (neutral: jamás dispara un rechazo por sí solo).
        """
        if not perfil_data:
            return 0.5
        perfil = perfil_data.get('perfil', perfil_data)
        regime = (features or {}).get('regime') or 'RANGE'
        patrones = perfil.get('por_regimen', {}).get(regime, {}).get('patrones', [])
        if not patrones:
            return 0.5

        lab_objetivo = 'LONG_STRONG' if direction == 'LONG' else 'SHORT_STRONG'
        lab_contraria = 'SHORT_STRONG' if direction == 'LONG' else 'LONG_STRONG'

        p0 = perfil.get('base_rates', {}).get(f"{regime}|{lab_objetivo}", 0.25)
        p0 = _clamp(p0 if p0 and p0 > 0 else 0.25, 0.05, 0.95)
        logit = math.log(p0 / (1 - p0))

        # Coincidencia de bucket cuando las features vienen dadas:
        # si el valor de la feature no cae en el rango del patrón, el patrón
        # no aplica a este snapshot (evita promediar evidencia irrelevante).
        feats = features or {}
        usados = 0
        for p in patrones[:12]:
            v = feats.get(p['feature'])
            if v is not None and not _valor_en_rango(float(v), p.get('rango_valor')):
                continue
            if p['label_objetivo'] == lab_objetivo:
                w = 0.25 * min(1.0, (p.get('n') or 0) / 200.0)
                logit += w * math.log(max(1.0, p.get('lift') or 1.0))
                usados += 1
            elif p['label_objetivo'] == lab_contraria:
                w = 0.25 * min(1.0, (p.get('n') or 0) / 200.0)
                logit -= w * math.log(max(1.0, p.get('lift') or 1.0))
                usados += 1

        if usados == 0:
            return 0.5
        prob = 1.0 / (1.0 + math.exp(-logit))
        return round(_clamp(prob, 0.02, 0.98), 4)

    # ══════════════════════════════════════════════════════════════════════════
    # F3.6: compute_confidence v2 — log-odds combinadas con near_miss_labels
    # ══════════════════════════════════════════════════════════════════════════
    async def compute_confidence_v2(self, perfil_data: dict, direction: str,
                                    features: dict = None,
                                    near_miss_context: dict = None) -> float:
        """
        P(rentable | ctx) + P(rentable_neto | NM, rejected_filter, regime).

        Combina:
          1. log-odds de patrones ACTIVE/STABLE del régimen (compute_confidence)
          2. log-odds de near_miss_labels con falso_negativo=1 para el (regime, rejected_filter)
        """
        prob_base = self.compute_confidence(perfil_data, direction, features)

        # Si no hay contexto de near-miss, devolver el base
        if not near_miss_context:
            return prob_base

        # Obtener P(rentable_neto | NM, tipo_rechazo, regime) de near_miss_labels
        tipo_rechazo = near_miss_context.get('rejected_filter')
        regime = near_miss_context.get('regime') or (features or {}).get('regime') or 'NEUTRAL'

        if not tipo_rechazo:
            return prob_base

        try:
            stats = await ldb.cargar_bypass_rule_stats(tipo_rechazo, regime)
        except Exception:
            # Si la función aún no existe, usar 0.5 neutral
            return prob_base

        if not stats or stats.get('n', 0) < 10:
            return prob_base

        p_nm = stats.get('win_rate', 0.5)
        p_nm = _clamp(p_nm, 0.05, 0.95)

        # Log-odds aditivas: logit_total = logit_base + w_nm * logit_nm
        logit_base = math.log(prob_base / (1 - prob_base))
        logit_nm = math.log(p_nm / (1 - p_nm))

        # Peso del near-miss según n muestras (más n = más confianza)
        w_nm = min(1.0, stats.get('n', 0) / 100.0) * 0.5  # máximo 50% de peso

        logit_total = logit_base + w_nm * logit_nm
        prob_total = 1.0 / (1.0 + math.exp(-logit_total))
        return round(_clamp(prob_total, 0.02, 0.98), 4)

    def log_prediccion(self, symbol: str, timestamp_15m: int, prob: float,
                       decision_sugerida: str, decision_tomada: str,
                       modo: str, direction: str = None, score_macro: int = None,
                       regime: str = None, prob_reversion: float = None):
        """Buffer RAM → predictions_log (flush en background)."""
        fila = {
            'symbol': symbol, 'timestamp_15m': int(timestamp_15m),
            'model_version': MODEL_VERSION, 'prob_rentable': prob,
            'prob_reversion': prob_reversion,
            'decision_sugerida': decision_sugerida,
            'score_macro': score_macro, 'direction': direction, 'regime': regime,
            'decision_tomada': decision_tomada, 'modo': modo,
        }
        with self._lock_t:
            self._pending_transiciones.append(('pred', fila))

    def log_exit_shadow(self, posicion_id: str, policy: dict, symbol: str = None):
        self.log_prediccion(
            symbol=symbol or 'UNKNOWN', timestamp_15m=_now_ms(),
            prob=policy.get('confianza') or 0.5,
            decision_sugerida=policy.get('accion', 'MANTENER'),
            decision_tomada='IGNORADA', modo='SHADOW',
            prob_reversion=policy.get('prob_reversion'))

    # ═════════════════════════════════════════════════════════════════════
    # Loop de background (Fases 1-8)
    # ═════════════════════════════════════════════════════════════════════
    async def run(self):
        print("  🧠 [LEARN] LearningEngine iniciado "
              f"(modo={getattr(self.cfg, 'learning_apply_mode', 'OFF')}, "
              "entry_rules="
              f"{getattr(self.cfg, 'learning_entry_rules_mode', 'OFF')}, "
              f"exit={getattr(self.cfg, 'learning_exit_mode', 'OFF')})")
        await self._verificar_f95_activo()
        tick = 0
        while not self._stop.is_set():
            try:
                await self._tick(tick)
            except Exception as e:
                print(f"  ⚠️ [LEARN] tick {tick}: {e}")
            tick += 1
            await asyncio.sleep(60)

    async def _warm_start_bb_hist(self):
        """F5.1/I79-A: siembra _bb_width_hist desde SQLite (ultimos 30 valores).

        Evita que el veto SQUEEZE quede ciego ~12.5h tras cada reinicio.
        """
        try:
            hist = await ldb.cargar_bb_width_hist(limit=30)
            c = self.collector
            with c._lock:
                for sym, vals in hist.items():
                    dq = c._bb_width_hist[sym]
                    for v in vals:
                        dq.append(v)
            self._bb_warm_hecho = True
            print(f"  [F5.1/I79] warm-start bb_width_hist: "
                  f"{len(hist)} simbolos sembrados")
        except Exception as e:
            print(f"  [F5.1/I79] warm-start bb_width_hist error: {e}")

    async def _tick(self, tick: int):
        ahora = time.time()

        # F5.1/I79-A: warm-start del histograma bb_width (una vez por proceso)
        if not getattr(self, '_bb_warm_hecho', False):
            await self._warm_start_bb_hist()

        # F10/B2/B4: flags manuales de mantenimiento
        await self._procesar_flags_manuales()

        # 1) Flush de snapshots + transiciones de régimen (batch executemany)
        filas = self.collector.drenar_buffer()
        if filas:
            await ldb.guardar_snapshots_batch(filas)
        trans = self.collector.drenar_transiciones()
        if trans:
            await ldb.guardar_regime_transitions_batch(trans)

        # F0.2b (B2, ruta A): flush de marcas de evento pendientes. Si
        # marcar_evento llego cuando el snapshot ya estaba volcado a SQLite,
        # quedo en _pending_markings; aqui se persiste con UPDATE puntual.
        with self.collector._lock:
            pendientes = list(self.collector._pending_markings)
            self.collector._pending_markings.clear()
        for (sym, tipo, eid, ts) in pendientes:
            def _upd(sym=sym, tipo=tipo, eid=eid, ts=ts):
                conn = ldb._get_conn()
                conn.execute(
                    "UPDATE feature_snapshots SET evento_asociado = ?, evento_id = ? "
                    "WHERE symbol = ? AND timestamp_15m = ?",
                    (tipo, eid, sym, ts))
                conn.commit()
            try:
                await ldb._run(_upd)
            except Exception as e:
                print(f"  [LEARN] marcar evento flush {sym}: {e}")

        # 2) Flush de exits y predicciones en RAM
        exits = self.exit_labeler.drenar_exits()
        for fila in exits:
            await ldb.guardar_exit_outcome(fila)
        with self._lock_t:
            preds = [f for k, f in self._pending_transiciones if k == 'pred']
            self._pending_transiciones = [x for x in self._pending_transiciones if x[0] != 'pred']
        for p in preds:
            await ldb.log_prediccion(p)

        # 3) Sync de velas cada 15 min (mirror MySQL → SQLite)
        if ahora - self._last_sync_velas > 900:
            self._last_sync_velas = ahora
            await self.labeler.sincronizar_velas(list(self.cfg.symbols))
            # F1.4: backfill v1.1 una sola vez por proceso (tras el 1er sync)
            if not getattr(self, '_backfill_v11_hecho', False):
                try:
                    n_bf = await ldb.backfill_features_v1_1()
                    self._backfill_v11_hecho = True
                    if n_bf:
                        print(f"  [F1.4] backfill v1.1: {n_bf} snapshots actualizados")
                except Exception as e_bf:
                    print(f"  [F1.4] backfill v1.1 error: {e_bf}")

        # 4) Labeler cada 10 min
        if ahora - self._last_label_run > 600:
            self._last_label_run = ahora
            n = await self.labeler.procesar_pendientes(list(self.cfg.symbols))
            if n:
                print(f"  🧠 [LEARN] {n} snapshots etiquetados")

        # 5) Validación de transiciones cada hora
        if ahora - self._last_transiciones_run > 3600:
            self._last_transiciones_run = ahora
            await self.transition_tracker.validar_transiciones_maduras()

# 6) Completar outcomes en predictions_log (cada hora)
        if ahora - self._last_outcomes_run > 3600:
            self._last_outcomes_run = ahora
            await ldb.completar_outcomes_predicciones(_now_ms())

            # P0.5: Agendar etiquetado de trend-ends (cada 6 horas)
            if ahora - getattr(self, '_last_trend_ends_run', 0) > 21600:
                self._last_trend_ends_run = ahora
                n_te = await self.etiquetar_trend_ends(list(self.cfg.symbols))
                if n_te > 0:
                    print(f"  🧠 [LEARN] {n_te} trend-end labels generados")

        # 6b) ANEXO A §5: drift detection (cada hora, solo alerta)
        if ahora - self._last_drift_run > 3600:
            self._last_drift_run = ahora
            for symbol in self.cfg.symbols:
                try:
                    drift = await self.drift_detector.detectar(symbol)
                    if drift.get('status') == 'ALERTA':
                        await ldb.guardar_drift_alert(symbol, drift)
                        if (ahora - self._drift_notificado.get(symbol, 0)) > 86400:
                            self._drift_notificado[symbol] = ahora
                            print(f"  ⚠️ [LEARN-DRIFT] {symbol}: features con drift "
                                  f"{drift['features_con_drift']} "
                                  f"(PSI {drift['psi_por_feature']})")
                            if (self.notifier and getattr(
                                    self.cfg, 'learning_alerta_telegram',
                                    True)):
                                try:
                                    await self.notifier.enviar_telegram(
                                        f"⚠️ <b>DRIFT DETECTADO — {symbol}</b>\n"
                                        f"Features con shift: "
                                        f"{', '.join(drift['features_con_drift'])}\n"
                                        f"PSI: <code>{drift['psi_por_feature']}</code>\n"
                                        f"<i>Revisar si los patrones siguen vigentes. "
                                        f"Sin auto-acción (§5.4).</i>")
                                except Exception:
                                    pass
                except Exception as e_drift:
                    print(f"  ⚠️ [LEARN-DRIFT] {symbol}: {e_drift}")

        # 6c) ANEXO A §4: guardrails financieros (cada 15 min)
        if ahora - self._last_guardrails_run > 900:
            self._last_guardrails_run = ahora
            self.guardrails.notifier = self.notifier
            await self.guardrails.evaluar()

        # F1.6: NearMissOutcomeImporter — MySQL → SQLite (cada 15 min)
        await self.nmi_importer.run(ahora)

        # F6.3: FireOutcomeImporter (cada 15 min) y F6.4 labeler (cada hora)
        await self.fire_importer.run(ahora)
        await self.breakout_labeler.run(ahora)

        # F14.1-4: pipeline de eventos (cada hora)
        if ahora - getattr(self, '_last_event_run', 0) > getattr(
                self.cfg, 'learning_event_pipeline_interval_seg', 3600):
            self._last_event_run = ahora
            try:
                await self.event_pipeline.run(ahora)
            except Exception as e:
                print(f"  ⚠️ [F14] pipeline: {e}")

        # F1.7: Health NMI monitor (cada hora)
        if ahora - getattr(self, '_last_nmi_health_run', 0) > 3600:
            self._last_nmi_health_run = ahora
            try:
                total, ultimo_ts = await ldb.contar_near_miss_labels()
                stale_h = (ahora - ultimo_ts) / 3600_000 if ultimo_ts else float('inf')
                print(f"  💓 [NMI-HEALTH] labels_total={total} | labels_stale_h={stale_h:.1f}")
                if stale_h > 48 and self.notifier:
                    await self.notifier.enviar_telegram(
                        f"⚠️ <b>NMI STALE</b>\n"
                        f"Último near_miss_label hace {stale_h:.1f}h (>48h). "
                        f"Revisar pipeline MySQL→SQLite.")
            except Exception as e:
                print(f"  ⚠️ [NMI-HEALTH] Error: {e}")

        # F3.4: False Negative Ratio guardrail (FNR>25% → demote all + alert)
        if ahora - getattr(self, '_last_fnr_check', 0) > 3600:
            self._last_fnr_check = ahora
            try:
                fnr, fn, tp, total = await ldb.calcular_fnr_ventana(horas=24 * 7)
                if total > 50 and fnr > 0.25:
                    modo_antes = getattr(self.cfg, 'learning_bypass_mode', 'OFF')
                    if modo_antes == 'ACTIVE':
                        self.cfg.learning_bypass_mode = 'SHADOW'
                        print(f"  🛑 [FNR-GUARDRAIL] FNR={fnr:.1%} > 25% en 7d → demote ALL bypass_rules to SHADOW")
                        if self.notifier:
                            await self.notifier.enviar_telegram(
                                f"🛑 <b>FNR GUARDRAIL</b>\n"
                                f"FNR={fnr:.1%} > 25% en 7 días (FN={fn}, TP={tp}, total={total})\n"
                                f"Modo bypass: ACTIVE → SHADOW")
            except Exception as e:
                print(f"  ⚠️ [FNR-GUARDRAIL] Error: {e}")

        # F3.5: Fire rate guardrail (>5 FIREs/día → SHADOW global)
        if ahora - getattr(self, '_last_fire_check', 0) > 3600:
            self._last_fire_check = ahora
            try:
                n_fire = await ldb.contar_predicciones_fire_periodo(horas=24.0)
                umbral_fire = getattr(self.cfg, 'learning_bypass_max_fire_dia', 5)
                if n_fire > umbral_fire:
                    modo_antes = getattr(self.cfg, 'learning_bypass_mode', 'OFF')
                    if modo_antes == 'ACTIVE':
                        self.cfg.learning_bypass_mode = 'SHADOW'
                        print(f"  🛑 [FIRE-GUARDRAIL] {n_fire} FIREs/24h > {umbral_fire} → demote bypass to SHADOW")
                        if self.notifier:
                            await self.notifier.enviar_telegram(
                                f"🛑 <b>FIRE RATE GUARDRAIL</b>\n"
                                f"{n_fire} FIREs en 24h > {umbral_fire} límite\n"
                                f"Modo bypass: ACTIVE → SHADOW")
            except Exception as e:
                print(f"  ⚠️ [FIRE-GUARDRAIL] Error: {e}")

        # F9.1: entry_rules block-rate guardrail (cada hora, ventana 24h)
        await self._guardrail_entry_rule_blocks(ahora)

        # 7) Learner diario a la hora configurada
        if self._es_hora_learner() and (ahora - self._last_learner_run > 20 * 3600):
            self._last_learner_run = ahora
            await self.entrenar_todo()
            try:
                rf = await ldb.calcular_regime_changes_per_month()
                print(f"  🧠 [F13a.5] reales={rf['real']}/{rf['changes']} | "
                      f"cambios/simbolo/mes={rf['per_symbol_month']} "
                      f"(reales={rf['per_symbol_month_real']}, "
                      f"simbolos={rf['symbols']}, meses={rf['months']}) "
                      f"-> walk_forward={rf['walk_forward']}")
            except Exception as e:
                print(f"  ⚠️ [F13a.5] {e}")

    def _es_hora_learner(self) -> bool:
        hora = (datetime.now(timezone.utc).hour + int(self.tz_offset)) % 24
        return hora == self.learner_hora_local

    async def entrenar_todo(self):
        """Fase 3/6/7: minería 3 ventanas + perfiles + trend-end model."""
        generado = _utc_iso()
        ahora = _now_ms()
        ventanas = {
            'SHORT': getattr(self.cfg, 'learning_ventana_short_dias', 30),
            'MEDIUM': getattr(self.cfg, 'learning_ventana_medium_dias', 180),
            'LONG': getattr(self.cfg, 'learning_ventana_long_dias', 1825),
        }
        total_patrones = 0
        for symbol in self.cfg.symbols:
            por_ventana = {}
            for nombre, dias in ventanas.items():
                rows = await ldb.cargar_dataset_labels(
                    symbol, ahora - dias * 86400_000, ahora)
                por_ventana[nombre] = self.pattern_learner.minar_ventana(
                    rows, ahora, symbol, regime='GLOBAL', ventana_nombre=nombre)
                # Minería por régimen confirmado
                for regime in ('RANGE', 'TREND_UP', 'TREND_DOWN', 'VOLATILE'):
                    sub = [r for r in rows if (r.get('regime_confirmado') or r.get('regime')) == regime]
                    por_ventana[nombre] += self.pattern_learner.minar_ventana(
                        sub, ahora, symbol, regime=regime, ventana_nombre=nombre)

            total_patrones += await self.pattern_learner.consolidar_capas(
                symbol, por_ventana, generado)

            patterns = await ldb.cargar_learned_patterns(symbol)
            # F3.7: base_rates reales desde feature_snapshots JOIN pattern_labels
            base_rates_reales = await ldb.calcular_base_rates_reales(symbol, horas=24 * 30)
            perfil = self.publisher.construir_perfil(symbol, patterns, base_rates_reales)
            await self.publisher.publicar(symbol, perfil)

            # TrendEndModel (P4)
            te_rows = await ldb.cargar_trend_end_dataset(
                symbol, ahora - 180 * 86400_000, ahora)
            self.trend_model.entrenar(symbol, te_rows)

        print(f"  🧠 [LEARN] learner diario completado: {total_patrones} patrones consolidados")

        # F4.4: Verificar learning_min_snapshots_perfil + alerta
        try:
            min_snaps = getattr(self.cfg, 'learning_min_snapshots_perfil', 300)
            for symbol in self.cfg.symbols:
                n_snaps = await ldb.contar_snapshots_ventana(symbol, horas=24*7)
                if n_snaps < min_snaps:
                    print(f"  ⚠️ [SNAPSHOTS] {symbol}: solo {n_snaps} snapshots en 7d "
                          f"(min {min_snaps} requeridos para perfil confiable)")
                    if self.notifier:
                        await self.notifier.enviar_telegram(
                            f"⚠️ <b>SNAPSHOTS INSUFICIENTES — {symbol}</b>\n"
                            f"Solo {n_snaps} snapshots en 7 días (mínimo {min_snaps} requeridos).\n"
                            f"Los perfiles de aprendizaje pueden no ser estadísticamente válidos.")
        except Exception as e:
            print(f"  ⚠️ [F4.4] Error verificando snapshots: {e}")

        # Cargar reglas de bypass activas al cache RAM (F2.3)
        try:
            bypass_rows = await ldb.cargar_bypass_rules_activas()
            self._bypass_cache = {}
            for r in bypass_rows:
                key = (r.get('symbol'), r.get('direction'), r.get('regime'), r.get('rejected_filter'))
                self._bypass_cache[key] = {
                    'condition_json': r.get('condition_json'),
                    'win_rate': r.get('win_rate'),
                    'wilson_lower': r.get('wilson_lower'),
                    'is_active': r.get('is_active'),
                    'n_occurrences': r.get('n_occurrences'),
                }
            print(f"  🧠 [BYPASS] {len(self._bypass_cache)} reglas cargadas en cache RAM")
        except Exception as e:
            print(f"  ⚠️ [BYPASS] Error cargando reglas al cache: {e}")

        # F3.1: Calibración inicial - minar reglas de bypass con históricos
        try:
            candidatos = await self.pattern_learner.minar_bypasses(
                min_samples=getattr(self.cfg, 'learning_bypass_min_samples', 30),
                min_wilson_lower=getattr(self.cfg, 'learning_bypass_min_wilson', 0.55))
            print(f"  🧠 [BYPASS-CALIB] {len(candidatos)} reglas candidatas minadas")
        except Exception as e:
            print(f"  ⚠️ [BYPASS-CALIB] Error: {e}")

        # F3.2/F3.3: Auto-promote SHADOW→ACTIVE / ACTIVE→SHADOW para reglas de bypass
        try:
            await self._auto_promote_demote_bypass_rules()
        except Exception as e:
            print(f"  ⚠️ [BYPASS-PROMOTE] Error: {e}")

        # F7.2-F7.4: mineros de entry_rules (FIRE / NEUTRAL / BREAKOUT)
        try:
            await self.pattern_learner.minar_fires()
        except Exception as e:
            print(f"  ⚠️ [ENTRY-MINE] FIRE error: {e}")
        try:
            await self.pattern_learner.minar_neutral_grids()
        except Exception as e:
            print(f"  ⚠️ [ENTRY-MINE] NEUTRAL error: {e}")
        try:
            await self.pattern_learner.minar_breakouts()
        except Exception as e:
            print(f"  ⚠️ [ENTRY-MINE] BREAKOUT error: {e}")

        # F9.3: promocion/demote ANTES de recargar cache (I-F9-2/I-F9-3)
        try:
            await self._auto_promote_demote_entry_rules()
        except Exception as e:
            print(f"  [ENTRY-PROMOTE] Error: {e}")

        # F7.5: cache RAM de entry_rules (F8 la consume)
        try:
            await self._recargar_entry_rules_cache()
        except Exception as e:
            print(f"  ⚠️ [ENTRY-RULES] Error cargando cache: {e}")

    async def _recargar_entry_rules_cache(self):
        """F7.5: carga entry_rules activas a RAM para F8 (EntryRuleEngine)."""
        reglas = await ldb.cargar_entry_rules_activas()
        cache = defaultdict(list)
        for r in reglas:
            key = (r.get('tipo_entrada'), r.get('symbol'),
                   r.get('direction'), r.get('regime'))
            cache[key].append(r)
        self._entry_rules_cache = dict(cache)
        self.entry_engine.cargar(reglas)   # F8.1: cache de serving
        print(f"  🧠 [ENTRY-RULES] {len(reglas)} reglas activas en cache RAM "
              f"({len(self._entry_rules_cache)} claves)")

    async def _auto_promote_demote_bypass_rules(self):
        """
        F3.2: SHADOW→ACTIVE si n≥50 y wilson_lower≥0.65 durante 7 días estable.
        F3.3: ACTIVE→SHADOW si wilson_lower<0.50 en ventana rodante de 30 labels.
        """
        todas = await ldb.cargar_bypass_rules_todas()
        ahora = _now_ms()
        siete_dias_ms = 7 * 86400_000

        for r in todas:
            symbol = r.get('symbol')
            direction = r.get('direction')
            regime = r.get('regime')
            rejected_filter = r.get('rejected_filter')
            is_active = r.get('is_active', 0)
            wilson_lower = r.get('wilson_lower', 0) or 0
            n_occ = r.get('n_occurrences', 0) or 0
            created_at = r.get('created_at')

            # F3.2: Promover SHADOW→ACTIVE
            if not is_active:
                if (n_occ >= getattr(self.cfg, 'learning_bypass_min_samples', 30) and
                        wilson_lower >= getattr(self.cfg, 'learning_bypass_min_wilson', 0.65) and
                        created_at and (ahora - created_at) >= siete_dias_ms):
                    await ldb.guardar_bypass_rule_estado(symbol, direction, regime,
                                                         rejected_filter, True,
                                                         wilson_lower, n_occ)
                    print(f"  🚀 [BYPASS-PROMOTE] {symbol}/{direction}/{regime}/{rejected_filter} "
                          f"SHADOW→ACTIVE (wilson={wilson_lower:.3f}, n={n_occ})")

            # F3.3: Demotear ACTIVE→SHADOW si wilson_lower < 0.50
            elif is_active and wilson_lower < 0.50:
                await ldb.guardar_bypass_rule_estado(symbol, direction, regime,
                                                     rejected_filter, False,
                                                     wilson_lower, n_occ)
                print(f"  ⚠️ [BYPASS-DEMOTE] {symbol}/{direction}/{regime}/{rejected_filter} "
                      f"ACTIVE→SHADOW (wilson={wilson_lower:.3f} < 0.50)")

    # ── trend-end labels batch (P4) ───────────────────────────────────────
    async def _auto_promote_demote_entry_rules(self):
        """F9.3: promocion conservadora de entry_rules.

        SHADOW->ACTIVE: n>=50, wilson_lower>=0.65 y created_at >= 7 dias.
        ACTIVE->SHADOW: wilson_lower < 0.50.
        I-F9-4: no promueve si hubo guardrail ENTRY_RULE_BLOCK_RATE en 7d.
        """
        reglas = await ldb.cargar_entry_rules_todas()
        ahora = _now_ms()
        siete_dias_ms = 7 * 86400_000
        cuarentena = await ldb.ultimo_guardrail_entry_rules(horas=24 * 7)
        for r in reglas:
            rid = r.get('id')
            if rid is None:
                continue
            n = int(r.get('n_occurrences') or 0)
            wilson = float(r.get('wilson_lower') or 0)
            wr = float(r.get('win_rate') or 0)
            accion = r.get('accion')
            wins = int(round(wr * n)) if n > 0 else 0
            _lo, hi = _wilson(wins, n) if n > 0 else (0.0, 1.0)
            es_block = (accion == 'BLOCK')
            created = _created_at_ms(r.get('created_at'))
            if not r.get('is_active'):
                if cuarentena:
                    continue
                if not (created and (ahora - created) >= siete_dias_ms):
                    continue
                if es_block:
                    max_hi = getattr(
                        self.cfg, 'learning_entry_block_promote_max_hi',
                        0.35)
                    if n >= 50 and hi <= max_hi:
                        await ldb.update_entry_rule_estado(rid, True)
                        print(f"  [ENTRY-PROMOTE] id={rid} "
                              f"{r.get('tipo_entrada')}/"
                              f"{r.get('direction')}/{r.get('regime')} "
                              f"SHADOW->ACTIVE BLOCK "
                              f"(hi={hi:.3f}, n={n})")
                elif n >= 50 and wilson >= 0.65:
                    await ldb.update_entry_rule_estado(rid, True)
                    print(f"  [ENTRY-PROMOTE] id={rid} "
                          f"{r.get('tipo_entrada')}/{r.get('direction')}/"
                          f"{r.get('regime')} SHADOW->ACTIVE "
                          f"(wilson={wilson:.3f}, n={n})")
            else:
                demotear = False
                if es_block:
                    min_hi = getattr(
                        self.cfg, 'learning_entry_block_demote_min_hi',
                        0.50)
                    demotear = (hi >= min_hi)
                else:
                    demotear = (wilson < 0.50)
                if demotear:
                    await ldb.update_entry_rule_estado(rid, False)
                    print(f"  [ENTRY-DEMOTE] id={rid} "
                          f"{r.get('tipo_entrada')}/{r.get('direction')}/"
                          f"{r.get('regime')} ACTIVE->SHADOW "
                          f"(accion={accion})")

    async def _guardrail_entry_rule_blocks(self, ahora: float):
        """F9.1: BLOCK > max_pct de FIREs (24h) -> SHADOW all + cuarentena.

        I-F9-7: criterio global (no por direccion), igual que demote_all.
        I-F9-8: solo audita/notifica si demote_all afecto reglas activas.
        """
        if ahora - getattr(self, '_last_entry_rule_guard', 0) <= 3600:
            return
        self._last_entry_rule_guard = ahora
        try:
            n_block, n_total = await ldb.contar_entry_rule_blocks(horas=24)
            max_pct = getattr(self.cfg,
                              'learning_entry_rule_max_block_pct', 0.40)
            if n_total > 20 and (n_block / n_total) > max_pct:
                n_dem = await ldb.demote_all_entry_rules()
                if not n_dem:
                    return
                await ldb.guardar_guardrail_event({
                    'timestamp_ms': int(ahora * 1000),
                    'tipo': 'ENTRY_RULE_BLOCK_RATE',
                    'severidad': 'ALTO',
                    'razon': (f"entry_rules bloquea {n_block}/{n_total} "
                              f"FIREs ({(n_block / n_total):.1%} > "
                              f"{max_pct:.0%}) en 24h"),
                    'accion_tomada': 'DEMOTE_ALL_ENTRY_RULES',
                    'modo_antes': getattr(self.cfg,
                                          'learning_entry_rules_mode',
                                          'OFF'),
                    'modo_despues': 'entry_rules=SHADOW',
                    'revisado_por_humano': 0,
                })
                print(f"  [ENTRY-GUARDRAIL] {n_block}/{n_total} FIREs "
                      f"bloqueados > {max_pct:.0%} -> "
                      f"{n_dem} entry_rules a SHADOW")
                try:
                    await self._recargar_entry_rules_cache()
                except Exception as e_reload:
                    print(f"  [ENTRY-GUARDRAIL] reload: {e_reload}")
                if (self.notifier and getattr(
                        self.cfg, 'learning_alerta_telegram', True)):
                    try:
                        await self.notifier.enviar_telegram(
                            f"ENTRY_RULES GUARDRAIL\n"
                            f"BLOCK {n_block}/{n_total} "
                            f"({(n_block / n_total):.1%}) > {max_pct:.0%} "
                            f"en 24h\n{n_dem} reglas -> SHADOW. "
                            f"Reactivacion manual.")
                    except Exception:
                        pass
        except Exception as e_guard:
            print(f"  [ENTRY-GUARDRAIL] Error: {e_guard}")

    async def _verificar_f95_activo(self):
        """F9.5/F11: ACTIVE (apply o entry_rules) sin F9.5 -> SHADOW.

        Si falta el marker ENTRY_RULES v1.0_f95 (deploy antiguo/mixto),
        degrada a SHADOW cada modo que este en ACTIVE. No hace nada en
        OFF/SHADOW. Errores de DB: no bloquea el arranque.
        """
        apply_mode = getattr(self.cfg, 'learning_apply_mode', 'OFF')
        entry_mode = getattr(
            self.cfg, 'learning_entry_rules_mode', 'OFF')
        if apply_mode != 'ACTIVE' and entry_mode != 'ACTIVE':
            return
        try:
            ok = await ldb.f95_aplicado()
        except Exception as e_f95:
            print(f"  [F9.5] verificacion marker: {e_f95}")
            return
        if ok:
            return
        if apply_mode == 'ACTIVE':
            self.cfg.learning_apply_mode = 'SHADOW'
        if entry_mode == 'ACTIVE':
            self.cfg.learning_entry_rules_mode = 'SHADOW'
        print("  [WARN] modo ACTIVE (apply/entry_rules) sin F9.5 aplicado "
              "(P1/P2/P3 sin cerrar) -> degradado a SHADOW")
        if self.notifier:
            try:
                await self.notifier.enviar_telegram(
                    "LEARNING ENGINE\nACTIVE (apply/entry_rules) sin F9.5 "
                    "aplicado -> degradado a SHADOW (P1/P2/P3 sin cerrar).")
            except Exception:
                pass

    async def _procesar_flags_manuales(self):
        """F10/B2/B4: flags de archivo procesados por _tick (<=60s).

        learning_force_run.flag         -> entrenar_todo() inmediato
        learning_revisar_guardrails.flag -> limpia cuarentena F9.5
        """
        try:
            if os.path.exists(self._flag_force_run):
                try:
                    os.remove(self._flag_force_run)
                except OSError:
                    pass
                print("  [F10] flag manual: forzando entrenar_todo()")
                self._last_learner_run = time.time()
                await self.entrenar_todo()
            if os.path.exists(self._flag_revisar_guardrails):
                try:
                    os.remove(self._flag_revisar_guardrails)
                except OSError:
                    pass
                n = await ldb.marcar_guardrails_entry_revisados()
                print(f"  [F10] flag manual: {n} guardrails revisados")
        except Exception as e_flags:
            print(f"  [F10] flags manuales error: {e_flags}")

    async def etiquetar_trend_ends(self, symbols: list, max_lote: int = 500):
        ahora = _now_ms()
        snaps = await ldb.cargar_snapshots_por_regimen(
            ('TREND_UP', 'TREND_DOWN'), desde_ms=ahora - 30 * 86400_000,
            hasta_ms=ahora - 2 * 3600_000, limit=max_lote)
        filas = []
        for s in snaps:
            velas = await ldb.cargar_velas_mirror(
                s['symbol'], int(s['timestamp_15m']), int(s['timestamp_15m']) + 2 * 3600_000)
            fila = self.exit_labeler.etiquetar_trend_end(s, velas)
            if fila:
                filas.append(fila)
        if filas:
            await ldb.guardar_trend_end_labels_batch(filas)
        return len(filas)

    # ══════════════════════════════════════════════════════════════════════════
    # F2.3: evaluar_bypass — SINCRONO (consulta cache en RAM, sin await)
    # ══════════════════════════════════════════════════════════════════════════
    def evaluar_bypass(self, symbol: str, direction: str, regime: str,
                       rejected_filter: str, context: dict) -> bool:
        """
        Consulta bypass_rules en cache RAM. Retorna True si debe ignorar el rechazo estatico.
        SIN async: solo lee diccionario en RAM, no bloquea el event loop.
        """
        import json as _json

        if getattr(self.cfg, 'learning_bypass_mode', 'OFF') == 'OFF':
            return False

        # Buscar regla especifica (symbol) -> global (None)
        for sym in (symbol, None):
            key = (sym, direction, regime, rejected_filter)
            rule = self._bypass_cache.get(key)
            if rule and rule.get('is_active'):
                if self._match_bypass_condition(rule.get('condition_json', '{}'), context):
                    if getattr(self.cfg, 'learning_bypass_mode', 'OFF') == 'SHADOW':
                        self._log_bypass_shadow(symbol, direction, regime, rejected_filter, rule)
                    return getattr(self.cfg, 'learning_bypass_mode', 'OFF') == 'ACTIVE'
        return False

    def _match_bypass_condition(self, condition_json: str, context: dict) -> bool:
        """Evalua condicion JSON contra contexto de features.

        P2-1c: acepta AMBOS formatos —
          anidado: {"adx_15m": {"_min": 40, "_max": 60}}   (producido por _generar_bins_bypass)
          plano:   {"adx_15m_min": 40}                      (formato heredado)
        Conservador: feature ausente en contexto → no matchea (False).
        F9.5-P1: delega en _match_condition_json (contrato unico).
        """
        return _match_condition_json(condition_json, context)

    def _log_bypass_shadow(self, symbol: str, direction: str, regime: str,
                           rejected_filter: str, rule: dict):
        """Loggea bypass en modo SHADOW (solo informativo, no ejecuta)."""
        print(f"  🧠 [BYPASS-SHADOW] {symbol} {direction} | regla={rejected_filter} "
              f"regimen={regime} | condicion={rule.get('condition_json')} "
              f"win_rate={rule.get('win_rate'):.3f} n={rule.get('n_occurrences')}")

    # P3-3: eliminado _cargar_bypass_cache (stub sin efecto; la carga real de
    # _bypass_cache ocurre inline en entrenar_todo).

    # ══════════════════════════════════════════════════════════════════════════
    # F1.6: NearMissOutcomeImporter — MySQL → SQLite (idempotente)
    # ══════════════════════════════════════════════════════════════════════════
    class NearMissOutcomeImporter:
        """
        Importa seguimientos finalizados de MySQL (near_miss_seguimientos)
        a SQLite (near_miss_labels). Idempotente por seguimiento_id.
        Excluye filas con mfe_pct=0 (asimetría de trayectorias, A8).
        """
        def __init__(self, learning_engine):
            self.le = learning_engine
            self._importados = set()  # seguimiento_ids ya importados
            self._last_run = 0

        async def run(self, ahora: float):
            """Ejecuta import cada 15 min."""
            if ahora - self._last_run < 900:
                return
            self._last_run = ahora

            try:
                rows = await cargar_near_miss_seguimientos_finalizados(limite=1000)
                if not rows:
                    return

                filas = []
                for r in rows:
                    sid = r["id"]
                    if sid in self._importados:
                        continue
                    # Excluir asimetría de trayectorias (A8): mfe_pct=0
                    if r.get("precio_max") == r.get("precio_inicio") and r.get("precio_min") == r.get("precio_inicio"):
                        continue

                    filas.append({
                        "seguimiento_id": sid,
                        "symbol": r["symbol"],
                        "timestamp_inicio": int(r["timestamp_inicio"] * 1000),
                        "timestamp_fin": int(r["timestamp_fin"] * 1000) if r.get("timestamp_fin") else None,
                        "regime": r.get("regime_4h") or "NEUTRAL",
                        "direction": r.get("direccion_nm"),
                        "tipo_rechazo": _normalizar_tipo_rechazo(
                            r.get("tipo_rechazo") or "DESCONOCIDO"),
                        "adx_15m": r.get("adx_15m"),
                        "rsi_15m": r.get("rsi_15m"),
                        "ema200_dist_pct": r.get("ema200_dist_pct"),
                        "ret_neto_2h_pct": r.get("ret_neto_2h_pct"),
                        "ret_neto_8h_pct": r.get("ret_neto_8h_pct"),  # NULL con tracking de 2h (P2-2, sin proxy)
                        "mfe_neto_pct": r.get("ret_neto_pct"),        # Proxy documentado (MySQL sin MFE propio)
                        "mae_neto_pct": None,
                        "breakeven_pct": r.get("breakeven_pct"),
                        "katr_umbral": r.get("katr_umbral"),
                        "rentable_neto_2h": 1 if (r.get("ret_neto_pct") or 0) > 0 else 0,
                        "rentable_neto_8h": 1 if (r.get("ret_neto_pct") or 0) > 0 else 0,
                        "bloqueo_correcto": 1 if r.get("acerto_bot") else 0,
                        "falso_negativo": 1 if r.get("falso_negativo") else 0,
                        "significativo_katr": 1 if r.get("significativo_katr") else 0,
                        "costo_oportunidad_usdt": r.get("costo_oportunidad_usdt"),
                    })
                    self._importados.add(sid)

                if filas:
                    n = await ldb.guardar_near_miss_labels_batch(filas)
                    print(f"  🧠 [NMI-IMPORTER] {n} near_miss_labels importados de MySQL")
            except Exception as e:
                print(f"  ⚠️ [NMI-IMPORTER] Error: {e}")

    def stop(self):
        self._stop.set()
        if self._task and not self._task.done():
            self._task.cancel()
        print("  🧠 [LEARN] LearningEngine detenido")
