import asyncio
import json
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, Optional, Tuple, Set
from config import CONFIG
from coin_config_adapter import get_coin_config, get_category_emoji
import pytz
import time

class SignalState:
    """Estado de la maquina de estados por simbolo — V5.7 Fases 1-5."""
    def __init__(self):
        self.estado = 'MONITOREO'
        self.velas_confirmacion = 0
        self.ultima_direccion = None
        self.ultimo_score = 0
        self.ultimos_params = None
        self.ultimo_disparo_timestamp_15m = 0
        self.ultimo_disparo_precio = 0.0
        self.ultimo_disparo_direccion = None
        self.ultimo_disparo_evaluado = False
        self.filtro_macro_aprobado = False
        self.direccion_filtro = None
        self.ultimo_filtro_timestamp = 0

        # FASE 3: Circuit breaker
        self.disparos_consecutivos = 0
        self.ultimo_disparo_fue_rentable = True
        self.circuit_breaker_activo = False
        self.circuit_breaker_hasta = 0
        self.capital_actual = CONFIG.grid_default_capital

        # FASE 4.5: Tracking de auditoria
        self._prev_filtro_aprobado = False
        self._prev_estado = 'MONITOREO'

        # Correcciones post-analisis cruzado
        self.score_macro_actual = 0
        self.armed_timestamp = 0
        self.direccion_ultima_valida = None
        self.score_bajo_desde = None

        # V4.2: PAUSA MANUAL
        self.moneda_pausada = False
        self.moneda_pausada_manual = False
        self.moneda_pausada_razon = None
        self.moneda_pausada_timestamp = 0

        # ═══════════════════════════════════════════════════════════════════════════════
        # FASE 5: GRID NEUTRAL — Estado persistente
        # ═══════════════════════════════════════════════════════════════════════════════
        self.neutral_grid_timestamp = 0  # Timestamp de entrada a NEUTRAL_GRID
        self.grid_params_neutral = None  # Parámetros del grid neutral activo
        # FASE 2.3: Contador de velas consecutivas para aborto de NEUTRAL_GRID
        self.neutral_grid_dir_consec = 0
        self.neutral_grid_dir_previa = 'NEUTRAL'
        self.neutral_grid_last_rechazo_ts = 0  # Cooldown para rechazos de grid neutral

        # FASE 1.2: Debounce de abortos al executor
        self._aborto_enviado_ts = 0

        # F0.6.A: cooldown real de 15 min (ms epoch). 0 = sin cooldown armado.
        self.cooldown_hasta = 0

        # F0.6.B: confirmacion de grid (Executor -> Signals)
        self.esperando_grid_ok = False
        self.grid_creado_ok = None
        self.grid_creado_motivo = None
        self.grid_creado_ts = 0          # time.time() (segundos)
        self.grid_fallos_consecutivos = 0
        self.grid_pausa_hasta = 0        # time.time() (segundos)
        self.fire_payload = None         # I24-A: contextos/prob para emitir al confirmar

        # F4.2: nivel de invalidacion de la ruta breakout (lo consume F3.2/F4.4)
        self.breakout_invalidation_level = None

        # FASE 5.5: Metricas diarias acumuladas
        self.metricas_dia: dict = {
            'score_max': 0,
            'score_min': 100,
            'score_sum': 0,
            'score_count': 0,
            'veces_cerca_umbral': 0,
            'veces_muy_cerca': 0,
            'veces_paso_umbral': 0,
            'score_max_timestamp': None,
            'score_min_timestamp': None,
            'estados_visitados': set(),
            'direcciones_detectadas': set(),
            'rechazos_frecuentes': {},
            'ultimo_log_continuo_ts': 0,
        }


class SignalGenerator:
    """
    Generador de senales V5.7 — Fases 1-5 implementadas.

    FASE 1: Post near-miss seguimiento persistente (MySQL/MariaDB)
    FASE 2: Volumen adaptativo por clase de moneda (volume_threshold en registry)
    FASE 3: RSI contextualizado (evaluar segun tendencia)
    FASE 4: Umbrales dinamicos por volatilidad historica (ATR percentil)
    FASE 5: Grid Neutral reformulado — 5 condiciones de entrada + 5 de aborto + timeout 30min
    FASE 6: Commitment score ELIMINADO completamente
    """

    def __init__(self, queue_in: asyncio.Queue, queue_out: asyncio.Queue):
        self.queue_in = queue_in
        self.queue_out = queue_out
        self.states: Dict[str, SignalState] = {s: SignalState() for s in CONFIG.symbols}

        self.indicadores_1m: Dict[str, dict] = {}
        self.indicadores_15m: Dict[str, dict] = {}
        self.indicadores_4h: Dict[str, dict] = {}

        self._atr_historico: Dict[str, list] = {s: [] for s in CONFIG.symbols}
        self._atr15m_historico: Dict[str, list] = {s: [] for s in CONFIG.symbols}
        self._rango_reciente: Dict[str, dict] = {s: {'highs': [], 'lows': []} for s in CONFIG.symbols}
        self._historial_1m: Dict[str, list] = {s: [] for s in CONFIG.symbols}

        self.audit_logger = None
        # LEARNING ENGINE (Fase 1): inyectado desde main.py si CONFIG.learning_enabled
        self.learning_engine = None
        # F13a (plan v7): funding/OI compartidos por main.py (por referencia)
        self.micro_features: dict = {}
        # V7.1 FASE 4: Debounce de CREAR_GRID para evitar spam al executor
        self._grid_pending_creation: Dict[str, float] = {}
        # FASE 4: Grid neutral ahora es manejado 100% por el executor
        
    ARMED_TIMEOUT_MIN = 30
    SCORE_DISPARO_MIN = 70
    SCORE_MANTENIMIENTO_ARMED = 50
    ADX_RECHAZO_MIN = 20

    UMBRAL_BLOQUEADO_ADX_EXTREMO = -1
    UMBRAL_BLOQUEADO_ADX_BAJO = -2

    # FASE 5.5: Umbrales para near-misses
    NEAR_MISS_UMBRAL_PCT = 0.70
    NEAR_MISS_MUY_CERCA_PCT = 0.85

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 2: VOLUMEN ADAPTATIVO POR CLASE DE MONEDA
    # ═══════════════════════════════════════════════════════════════════════════════
    def _get_volume_threshold(self, symbol: str) -> float:
        """Obtiene el umbral de volumen adaptativo desde el registry."""
        coin_config = CONFIG.coin_registry.get(symbol, {})
        return coin_config.get('volume_threshold', 0.7)

    def _calcular_adx_min(self, symbol: str) -> float:
        """FASE 4.2: Usa adx_min del perfil ya fusionado en get_coin_config."""
        coin_cfg = get_coin_config(symbol)
        return coin_cfg.get('adx_min', CONFIG.adx_min_trend_global)

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 3: RSI CONTEXTUALIZADO
    # ═══════════════════════════════════════════════════════════════════════════════
    def evaluar_rsi_oxigeno(self, rsi: float, direction: str, adx: float, trend_strength: str) -> Tuple[str, str]:
        """
        FASE 1.2: RSI direccional reformulado.
        ÚNICA autoridad. Elimina doble validación con CONFIG.rsi_macro_*.
        """
        if direction == "SHORT":
            if rsi < CONFIG.rsi_extremo_short_min:
                return "RECHAZAR", f"RSI sobreventa extrema ({rsi:.1f}) — posible rebote"
            elif rsi < 40:
                return "PERMITIR", f"RSI {rsi:.1f} en SHORT — momentum bajista confirmado"
            elif rsi < 50:
                return "PERMITIR", f"RSI {rsi:.1f} en SHORT — aceptable"
            else:
                return "RECHAZAR", f"RSI alto {rsi:.1f} para SHORT — momentum alcista interno"
        elif direction == "LONG":
            if rsi > CONFIG.rsi_extremo_long_max:
                return "RECHAZAR", f"RSI sobrecompra extrema ({rsi:.1f}) — posible correccion"
            elif rsi > 55:
                return "PERMITIR", f"RSI {rsi:.1f} en LONG — momentum alcista confirmado"
            elif rsi > 45:
                return "PERMITIR", f"RSI {rsi:.1f} en LONG — aceptable"
            else:
                return "RECHAZAR", f"RSI bajo {rsi:.1f} para LONG — momentum bajista interno"
        else:
            return "PERMITIR", f"RSI {rsi:.1f} en direccion NEUTRAL"

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 4: UMBRALES DINAMICOS POR VOLATILIDAD HISTORICA
    # ═══════════════════════════════════════════════════════════════════════════════
    def calcular_umbral_base(self, symbol: str, atr_percentil: float, coin_config: dict) -> int:
        """
        Calcula umbral base dinamico segun percentil del ATR historico.
        ATR bajo = mas selectivo, ATR alto = mas permisivo.
        """
        base_threshold = coin_config.get('base_threshold', 70)
        if atr_percentil < 20:
            return max(50, base_threshold - 15)
        elif atr_percentil < 40:
            return max(55, base_threshold - 10)
        elif atr_percentil > 80:
            return min(85, base_threshold + 10)
        else:
            return base_threshold

    def _get_atr_percentil(self, symbol: str) -> float:
        """Calcula el percentil del ATR actual respecto al historico."""
        atr_historico = self._atr15m_historico.get(symbol, [])
        if len(atr_historico) < 20:
            return 50.0
        atr_actual = atr_historico[-1] if atr_historico else 0
        if atr_actual <= 0:
            return 50.0
        menores = sum(1 for a in atr_historico if a < atr_actual)
        return (menores / len(atr_historico)) * 100

    # ═══════════════════════════════════════════════════════════════════════════════
    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 5: GRID NEUTRAL — EVALUACION DE ENTRADA
    # ═══════════════════════════════════════════════════════════════════════════════
    # ═══════════════════════════════════════════════════════════════════════════════
    def _contexto_entry_rules(self, symbol: str, i15: dict = None) -> dict:
        """F8 - I97 Ruta A: contexto con claves canonicas de los mineros F7.

        Merge de collector.ultima_fila (features v1.1) + aliases calculados
        desde i15. No sobreescribe valores ya presentes.
        Claves: adx_15m, rsi_15m, atr_pct_15m, ema200_dist_pct,
        volume_ratio, volume_ratio_15m, mfm_sma5, er_15m,
        bb_width_pct_pct, atr_ratio_1m_15m, roc_4v_pct.
        """
        i15 = i15 or self.indicadores_15m.get(symbol, {}) or {}
        ctx = {}
        if self.learning_engine is not None:
            try:
                ctx.update(
                    self.learning_engine.collector.ultima_fila(symbol) or {})
            except Exception:
                pass

        price = i15.get('close') or 0
        atr = i15.get('atr') or 0
        ema200 = i15.get('ema200_15m')
        vol = i15.get('volume') or 0
        vol_sma = i15.get('volume_sma20') or 0
        vol_ratio = (vol / vol_sma) if vol_sma else None

        def _set_si_falta(k, v):
            if ctx.get(k) is None and v is not None:
                ctx[k] = v

        _set_si_falta('adx_15m', i15.get('adx'))
        _set_si_falta('rsi_15m', i15.get('rsi'))
        _set_si_falta('atr_pct_15m',
                      (atr / price * 100.0) if price > 0 and atr else None)
        _set_si_falta('ema200_dist_pct',
                      ((price - ema200) / ema200 * 100.0)
                      if ema200 and price else None)
        _set_si_falta('volume_ratio', vol_ratio)
        _set_si_falta('volume_ratio_15m', vol_ratio)
        _set_si_falta('mfm_sma5', i15.get('mfm_sma5'))
        return ctx

    def evaluar_grid_neutro(self, symbol: str, i15: dict) -> Tuple[bool, str]:
        """
        Evalua las 5 condiciones de entrada al estado NEUTRAL_GRID.
        Retorna: (entrar, razon)

        Condiciones de entrada:
        1. ADX < 20 (sin tendencia fuerte)
        2. RSI entre 40-60 (no extremos)
        3. ATR percentil 30-70 (volatilidad moderada)
        4. Precio cerca de EMA50 (< 1% distancia)
        5. MACD histograma cerca de 0 (|hist| < 0.2 * ATR en terminos de precio)
        6. F5.1 VETO SQUEEZE: bb_width_pct_pct < 30 (compresion previa a
           expansion) -> NO entrar a neutral
        """
        rechazos = []

        # 6. F5.1/I76: VETO DE SQUEEZE (primero, para que el motivo lo incluya)
        _fila_v11 = {}
        if self.learning_engine is not None:
            try:
                _fila_v11 = self.learning_engine.collector.ultima_fila(symbol)
            except Exception:
                _fila_v11 = {}
        bb_width_pct_pct = _fila_v11.get('bb_width_pct_pct')
        _squeeze_umbral = getattr(
            CONFIG, 'learning_squeeze_bb_pct_threshold', 30.0)
        if (bb_width_pct_pct is not None
                and bb_width_pct_pct < _squeeze_umbral):
            rechazos.append(
                f"SQUEEZE: BB width en p{bb_width_pct_pct:.0f} "
                f"(<{_squeeze_umbral:.0f}, compresion previa a expansion)")

        # 1. ADX bajo
        adx = i15.get('adx', 0)
        if adx is None or np.isnan(adx):
            return False, "ADX no disponible"
        if adx >= CONFIG.grid_neutral_adx_max:
            rechazos.append(f"ADX {adx:.1f} >= {CONFIG.grid_neutral_adx_max} (tendencia detectada)")

        # 2. RSI neutral
        rsi = i15.get('rsi', 50)
        if rsi < CONFIG.grid_neutral_rsi_min:
            rechazos.append(f"RSI {rsi:.1f} < {CONFIG.grid_neutral_rsi_min} (sobreventa)")
        elif rsi > CONFIG.grid_neutral_rsi_max:
            rechazos.append(f"RSI {rsi:.1f} > {CONFIG.grid_neutral_rsi_max} (sobrecompra)")

        # 3. ATR percentil moderado (usa config, no hardcode)
        atr = i15.get('atr', 0)
        atr_hist = self._atr15m_historico.get(symbol, [])
        atr_pct_min = CONFIG.grid_neutral_atr_percentil_min
        atr_pct_max = CONFIG.grid_neutral_atr_percentil_max
        if len(atr_hist) >= 20 and atr > 0:
            atr_p = np.percentile(atr_hist, [atr_pct_min, atr_pct_max])
            if atr < atr_p[0]:
                rechazos.append(f"ATR {atr:.6f} < p{atr_pct_min:.0f} {atr_p[0]:.6f} (volatilidad muy baja)")
            elif atr > atr_p[1]:
                rechazos.append(f"ATR {atr:.6f} > p{atr_pct_max:.0f} {atr_p[1]:.6f} (volatilidad muy alta)")

        # 4. Precio cerca de EMA50
        price = i15.get('close', 0)
        ema50 = i15.get('ema50_15m') or price
        if price > 0 and ema50 > 0:
            distancia_pct = abs(price - ema50) / ema50 * 100
            if distancia_pct > 1.0:
                rechazos.append(f"Precio {distancia_pct:.2f}% lejos de EMA50")

        # 5. MACD cerca de cero
        macd_hist = i15.get('macd_hist', 0)
        if macd_hist is not None and price > 0 and atr > 0:
            macd_en_atr = abs(macd_hist) / atr if atr > 0 else float('inf')
            if macd_en_atr > 0.5:
                rechazos.append(f"MACD {macd_hist:.4f} lejos de 0 ({macd_en_atr:.1f}x ATR)")

        if rechazos:
            return False, f"Grid neutral rechazado: {'; '.join(rechazos[:2])}"

        # -- F8.3: entry_rules NEUTRAL (F7: direction='NEUTRAL', regime=None)
        _entry_mode = getattr(CONFIG, 'learning_entry_rules_mode', 'OFF')
        if (self.learning_engine is not None and
                _entry_mode in ('SHADOW', 'ACTIVE')):
            try:
                _block, _motivo, _ = (
                    self.learning_engine.entry_engine.evaluar(
                        tipo='NEUTRAL', symbol=symbol, direction='NEUTRAL',
                        regime=None,
                        context=self._contexto_entry_rules(symbol, i15),
                        score_actual=0))  # F9.5-P3: placeholder (sin score)
                if _block and _entry_mode == 'ACTIVE':
                    return False, f"entry_rule_bloquea: {_motivo}"
                if _block:
                    print(f"  [ENTRY-RULE-SHADOW] {symbol} NEUTRAL "
                          f"bloquearia | {_motivo}")
            except Exception as e_entry:
                print(f"  [ENTRY-RULE] NEUTRAL {symbol}: {e_entry}")
        # -- fin F8.3 -------------------------------------------------------

        return True, "Condiciones de grid neutral cumplidas"

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 5: GRID NEUTRAL — EVALUACION DE ABORTO (5 condiciones)
    # ═══════════════════════════════════════════════════════════════════════════════
    def evaluar_aborto_neutral_grid(self, symbol: str, i15: dict, state: SignalState, timeout_moneda: int) -> Tuple[bool, str]:
        """
        Evalua las condiciones de aborto del estado NEUTRAL_GRID.
        Se ejecuta en cada vela 15m mientras esta en NEUTRAL_GRID.
        Retorna: (abortar, razon)

        Condiciones de aborto (Fix E - Bloque 2):
        1. Timeout > timeout_moneda (única salida no-forzada)
        2. ATR explosivo: ATR > p80 * 2.5 (umbral elevado, era 1.5)

        ADX y RSI NO deben abortar neutral: son señales direccionales.
        Si ADX sube, el mecanismo neutral_grid_dir_consec >= 2 ya migra
        la señal a LONG/SHORT sin cerrar el grid. El executor gestiona salida.
        """
        ahora = int(datetime.now(pytz.UTC).timestamp())

        # 1. Timeout adaptativo por moneda
        if state.neutral_grid_timestamp > 0:
            tiempo_min = (ahora - state.neutral_grid_timestamp) / 60
            if tiempo_min > timeout_moneda:
                return True, f"Timeout: {tiempo_min:.0f}min > {timeout_moneda}min"

        # 2. F5.2/I76/I80-A: EXPANSION DE VOLATILIDAD 1m vs 15m (live, normalizado)
        _i1m_ab = self.indicadores_1m.get(symbol, {})
        _atr_1m_ab = _i1m_ab.get('atr_1m') if _i1m_ab else None
        _atr15_ab = i15.get('atr', 0)
        if _atr_1m_ab and _atr15_ab and float(_atr15_ab) > 0:
            _ratio_ab = float(_atr_1m_ab) / float(_atr15_ab)
            _ratio_norm = _ratio_ab * (15 ** 0.5)
            if _ratio_norm > 1.5:
                return True, (f"EXPANSION_ATR: atr_ratio_norm={_ratio_norm:.2f}"
                              f" > 1.5 (raw={_ratio_ab:.2f})")

        # 2. ATR explosivo: umbral más alto (2.5 en vez de 1.5)
        atr = i15.get('atr', 0)
        atr_hist = self._atr15m_historico.get(symbol, [])
        if len(atr_hist) >= 20 and atr > 0:
            atr_p80 = np.percentile(atr_hist, 80)
            if atr_p80 > 0 and atr > atr_p80 * 2.5:
                return True, f"ATR explosivo: {atr:.6f} > p80*2.5 ({atr_p80*2.5:.6f})"

        return False, ""

    # ═══════════════════════════════════════════════════════════════════════════════
    # METODOS DE PAUSA / REANUDACION
    # ═══════════════════════════════════════════════════════════════════════════════
    async def pausar_moneda_manual(self, symbol: str, razon: str = "Comando usuario") -> bool:
        if symbol not in self.states:
            return False
        state = self.states[symbol]
        if state.moneda_pausada_manual:
            return False

        estado_anterior = state.estado
        
        # FASE 1.3: Abortar grid neutral activo antes de pausar
        if state.estado == 'NEUTRAL_GRID' and hasattr(self, 'executor') and self.executor:
            await self._enviar_aborto_seguro(symbol, 'pausa_manual')
            print(f"  [PAUSA] {symbol} Grid neutral abortado antes de pausar")
        
        state.moneda_pausada_manual = True
        state.moneda_pausada = True
        state.moneda_pausada_razon = razon
        state.moneda_pausada_timestamp = int(datetime.now(pytz.UTC).timestamp())

        state.estado = 'MONITOREO'
        state.velas_confirmacion = 0
        state.filtro_macro_aprobado = False
        state.direccion_filtro = None
        state.armed_timestamp = 0
        state.score_bajo_desde = None
        # FASE 5: Reset de neutral_grid al pausar
        state.neutral_grid_timestamp = 0

        print(f"  [PAUSA] {symbol} PAUSADA MANUALMENTE | Razon: {razon} | Estado previo: {estado_anterior}")
        return True

    def reanudar_moneda_manual(self, symbol: str) -> bool:
        if symbol not in self.states:
            return False
        state = self.states[symbol]
        if not state.moneda_pausada_manual:
            return False

        state.moneda_pausada_manual = False
        state.moneda_pausada = False
        state.moneda_pausada_razon = None
        state.moneda_pausada_timestamp = 0
        state.score_bajo_desde = None

        print(f"  [RESUME] {symbol} REANUDADA MANUALMENTE | Monitoreo reiniciado")
        return True

    async def pausar_todas_manual(self, razon: str = "Comando usuario") -> list:
        pausadas = []
        for symbol in CONFIG.symbols:
            if await self.pausar_moneda_manual(symbol, razon):
                pausadas.append(symbol)
        return pausadas

    def reanudar_todas_manual(self) -> list:
        reanudadas = []
        for symbol in CONFIG.symbols:
            if self.reanudar_moneda_manual(symbol):
                reanudadas.append(symbol)
        return reanudadas

    def get_monedas_pausadas(self) -> Dict[str, dict]:
        resultado = {}
        for symbol, state in self.states.items():
            if state.moneda_pausada or state.moneda_pausada_manual:
                resultado[symbol] = {
                    'pausa_manual': state.moneda_pausada_manual,
                    'pausa_auto': state.moneda_pausada,
                    'razon': state.moneda_pausada_razon,
                    'timestamp': state.moneda_pausada_timestamp,
                    'estado_maquina': state.estado
                }
        return resultado

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 1.2: CENTRALIZADOR DE ABORTOS CON DEBOUNCE
    # ═══════════════════════════════════════════════════════════════════════════════
    async def _enviar_aborto_seguro(self, symbol: str, razon: str):
        """
        Envía un aborto al executor máximo una vez por minuto.
        Evita spam de abortos múltiples para el mismo grid.
        """
        state = self.states.get(symbol)
        if not state:
            return
        ahora = int(datetime.now(pytz.UTC).timestamp())
        if getattr(state, '_aborto_enviado_ts', 0) > ahora - 60:
            print(f"  [ABORTO] {symbol} Aborto ya enviado hace <60s, ignorando: {razon}")
            return
        if hasattr(self, 'executor') and self.executor:
            try:
                await self.executor.queue.put({
                    'tipo': 'ABORTAR_GRID',
                    'symbol': symbol,
                    'razon': razon
                })
                state._aborto_enviado_ts = ahora
                # V7.1 FASE 4: Limpiar debounce de creación al abortar
                if symbol in self._grid_pending_creation:
                    del self._grid_pending_creation[symbol]
                    print(f"  [V7.1] {symbol} Debounce CREAR_GRID limpiado por aborto")
                print(f"  [ABORTO] {symbol} Enviado al executor | Razón: {razon}")
            except Exception as e:
                print(f"  ⚠️ [ABORTO] Error enviando aborto {symbol}: {e}")
                
    # ═══════════════════════════════════════════════════════════════════════════════
    # LOOP PRINCIPAL
    # ═══════════════════════════════════════════════════════════════════════════════
    async def run(self):
        while True:
            tf, symbol, data = await self.queue_in.get()

            if tf == '1m':
                self.indicadores_1m[symbol] = data
                self._alimentar_historial_1m(symbol, data)
                await self._actualizar_estado_maquina(symbol)
                if self.states[symbol].estado == 'ARMED':
                    await self.evaluar_gatillo(symbol)

            elif tf == '15m':
                self.indicadores_15m[symbol] = data
                # ── LEARNING ENGINE Fase 1 (corrección C-4): snapshot al cierre de
                #    vela, ANTES de cualquier lógica de decisión y del `continue`
                #    del aborto NEUTRAL_GRID (si no, se pierden snapshots).
                if self.learning_engine is not None:
                    _t0_lat = time.perf_counter()
                    try:
                        self.learning_engine.on_vela_15m(symbol)
                    except Exception as e_learn:
                        print(f"  ⚠️ [LEARN] hook {symbol}: {e_learn}")
                    finally:
                        _dt_ms = (time.perf_counter() - _t0_lat) * 1000.0
                        if _dt_ms > getattr(
                                CONFIG, 'learning_latency_warn_ms', 200):
                            print(f"  ⏱️ [LAT] on_vela_15m {symbol}: "
                                  f"{_dt_ms:.0f}ms")
                atr_val = data.get('atr')
                if atr_val and atr_val > 0:
                    self._atr_historico[symbol].append(atr_val)
                    if len(self._atr_historico[symbol]) > 500:
                        self._atr_historico[symbol] = self._atr_historico[symbol][-500:]

                    self._atr15m_historico[symbol].append(atr_val)
                    if len(self._atr15m_historico[symbol]) > CONFIG.atr_percentil_ventana:
                        self._atr15m_historico[symbol] = self._atr15m_historico[symbol][-CONFIG.atr_percentil_ventana:]

                if data.get('high') and data.get('low'):
                    self._rango_reciente[symbol]['highs'].append(data['high'])
                    self._rango_reciente[symbol]['lows'].append(data['low'])
                    if len(self._rango_reciente[symbol]['highs']) > 20:
                        self._rango_reciente[symbol]['highs'] = self._rango_reciente[symbol]['highs'][-20:]
                        self._rango_reciente[symbol]['lows'] = self._rango_reciente[symbol]['lows'][-20:]

                # -------------------------------------------------------------------
                # FASE 5: Evaluar aborto de NEUTRAL_GRID en cada vela 15m
                # -------------------------------------------------------------------
                state = self.states[symbol]
                
                # FIX: Solo evaluar aborto si estamos realmente en NEUTRAL_GRID
                if state.estado == 'NEUTRAL_GRID':
                    abortar, razon = self.evaluar_aborto_neutral_grid(
                        symbol=symbol,
                        i15=data,
                        state=state,
                        timeout_moneda=CONFIG.grid_neutral_timeout_min
                    )
                    if abortar:
                        state.estado = 'MONITOREO'
                        state.neutral_grid_timestamp = 0
                        state.grid_params_neutral = None
                        state.filtro_macro_aprobado = False
                        state.direccion_filtro = None
                        # V7.1 FASE 4: Limpiar debounce al salir de NEUTRAL_GRID por aborto macro
                        if symbol in self._grid_pending_creation:
                            del self._grid_pending_creation[symbol]
                        print(f"  [NEUTRAL_GRID] {symbol} -> MONITOREO (aborto: {razon})")
                        # F5.3/I77: expansion ATR -> label para el learning
                        if razon.startswith('EXPANSION_ATR') and self.audit_logger:
                            try:
                                _ema200_ex = data.get('ema200_15m')
                                _px_ex = data.get('close', 0)
                                await self.audit_logger.iniciar_seguimiento_near_miss(
                                    symbol=symbol,
                                    score=state.score_macro_actual,
                                    umbral=70,
                                    direccion='NEUTRAL', precio=_px_ex,
                                    filtros_rechazo=[razon],
                                    contexto={
                                        'tipo': 'EXPANSION_ATR',
                                        'razon': razon,
                                        'timestamp_15m': data.get('timestamp', 0),
                                    },
                                    regime_4h=self._determinar_regimen_4h(symbol),
                                    adx_15m=data.get('adx'),
                                    rsi_15m=data.get('rsi'),
                                    ema200_dist_pct=(
                                        ((_px_ex - _ema200_ex) / _ema200_ex) * 100.0
                                        if _ema200_ex and _px_ex else 0.0),
                                    tipo_rechazo='EXPANSION_ATR')
                            except Exception as e_nm_ex:
                                print(f"  [F5.3] near-miss EXPANSION {symbol}: {e_nm_ex}")
                        await self._enviar_aborto_seguro(symbol, razon)
                        
                        if self.audit_logger:
                            await self.audit_logger.log_evento_grid_simulacion(
                                symbol=symbol, tipo='NEUTRAL_GRID_ABORT', grid_id=0,
                                evento_simulacion={'razon': razon}, pnl_acumulado=0.0
                            )
                            await self.audit_logger.log_cambio_estado(
                                symbol=symbol,
                                de='NEUTRAL_GRID',
                                a='MONITOREO',
                                direccion='NEUTRAL',
                                score_macro=state.score_macro_actual
                            )
                            state._prev_estado = 'MONITOREO'
                        continue  # No evaluar filtro macro este ciclo

                await self.evaluar_filtro_macro(symbol)
                
            elif tf == '4h':
                self.indicadores_4h[symbol] = data

                # CR1 FASE 4: Cuando llega 4h, reevaluar dirección si hay estado ARMED/MONITOREO
                state = self.states[symbol]
                if state.estado in ('ARMED', 'MONITOREO') and not state.moneda_pausada and not state.moneda_pausada_manual:
                    print(f"  [CR1] {symbol} 4h disponible, reevaluando filtro macro...")
                    await self.evaluar_filtro_macro(symbol)

    # ═══════════════════════════════════════════════════════════════════════════════
    # FASE 5.5: LOG CONTINUO Y NEAR-MISSES
    # ═══════════════════════════════════════════════════════════════════════════════
    async def _reiniciar_metricas_dia(self, symbol: str):
        """FIX #3: Reinicia métricas diarias si cambió el día."""
        state = self.states[symbol]
        ahora = datetime.now(pytz.UTC).strftime('%Y-%m-%d')
        if state.metricas_dia.get('fecha') != ahora:
            state.metricas_dia = {
                'fecha': ahora,
                'score_max': 0,
                'score_min': 100,
                'score_sum': 0,
                'score_count': 0,
                'veces_cerca_umbral': 0,
                'veces_muy_cerca': 0,
                'veces_paso_umbral': 0,
                'score_max_timestamp': None,
                'score_min_timestamp': None,
                'estados_visitados': set(),
                'direcciones_detectadas': set(),
                'rechazos_frecuentes': {},
                'ultimo_log_continuo_ts': 0,
            }

    async def _log_continuo(self, symbol: str, data: dict):
        if not self.audit_logger:
            return

        # FIX #3: Reiniciar métricas si cambió el día
        await self._reiniciar_metricas_dia(symbol)

        state = self.states[symbol]
        i15 = self.indicadores_15m.get(symbol, {})
        if not i15:
            return

        timestamp = i15.get('timestamp', 0)
        if timestamp == state.metricas_dia['ultimo_log_continuo_ts']:
            return
        state.metricas_dia['ultimo_log_continuo_ts'] = timestamp

        score = state.score_macro_actual
        state.metricas_dia['score_sum'] += score
        state.metricas_dia['score_count'] += 1
        if score > state.metricas_dia['score_max']:
            state.metricas_dia['score_max'] = score
            state.metricas_dia['score_max_timestamp'] = timestamp
        if score < state.metricas_dia['score_min']:
            state.metricas_dia['score_min'] = score
            state.metricas_dia['score_min_timestamp'] = timestamp

        state.metricas_dia['estados_visitados'].add(state.estado)
        if state.direccion_filtro:
            state.metricas_dia['direcciones_detectadas'].add(state.direccion_filtro)
        elif state.direccion_ultima_valida:
            state.metricas_dia['direcciones_detectadas'].add(state.direccion_ultima_valida)

        await self.audit_logger.log_continuo(
            symbol=symbol,
            timestamp=timestamp,
            estado_maquina=state.estado,
            score_macro=score,
            direccion=state.direccion_filtro or state.direccion_ultima_valida,
            contexto={
                'precio': i15.get('close'),
                'rsi': i15.get('rsi'),
                'adx': i15.get('adx'),
                'atr': i15.get('atr'),
                'macd_hist': i15.get('macd_hist'),
                'volumen_ratio': i15.get('volume') / i15.get('volume_sma20', 1) if i15.get('volume_sma20') else 0,
                'mfm_sma5': i15.get('mfm_sma5'),
                'ema200_15m': i15.get('ema200_15m'),
                'ema50_15m': i15.get('ema50_15m'),
            }
        )

    async def _evaluar_near_misses(self, symbol: str, score_macro: int, umbral: int,
                                    rechazos: list, direction: str, filtro_aprobado: bool):
        if not self.audit_logger:
            return

        state = self.states[symbol]
        i15 = self.indicadores_15m.get(symbol, {})

        umbral_efectivo = umbral if umbral > 0 else self._calcular_umbral_filtro(symbol)
        if umbral_efectivo <= 0:
            umbral_efectivo = 70

        near_miss = False
        tipo_near_miss = None
        detalle = {}

        if score_macro >= umbral_efectivo and not filtro_aprobado:
            near_miss = True
            tipo_near_miss = "SCORE_PASA_OTRO_FILTRO_NO"
            detalle = {
                'score': score_macro,
                'umbral': umbral_efectivo,
                'razon': 'Score pasa umbral pero otro filtro rechaza',
                'rechazos': rechazos,
                'direccion': direction
            }
        # FIX 0.1: Reordenar tiers de mayor a menor para evitar solapamiento
        elif score_macro >= umbral_efectivo * self.NEAR_MISS_MUY_CERCA_PCT:  # 0.85
            near_miss = True
            tipo_near_miss = "MUY_CERCA_DEL_UMBRAL"
            detalle = {
                'score': score_macro,
                'umbral': umbral_efectivo,
                'porcentaje_umbral': round(score_macro / umbral_efectivo * 100, 1),
                'razon': f'Score al {round(score_macro / umbral_efectivo * 100, 0)}% del umbral',
                'rechazos': rechazos,
                'direccion': direction
            }
            state.metricas_dia['veces_muy_cerca'] += 1
        elif score_macro >= umbral_efectivo * 0.75:  # FIX: Umbral 75% (antes era imposible)
            near_miss = True
            tipo_near_miss = "EN_ZONA_DE_INTERES"
            detalle = {
                'score': score_macro,
                'umbral': umbral_efectivo,
                'porcentaje_umbral': round(score_macro / umbral_efectivo * 100, 1),
                'razon': f'Score al {round(score_macro / umbral_efectivo * 100, 0)}% del umbral — seguimiento preventivo',
                'rechazos': rechazos,
                'direccion': direction
            }
            state.metricas_dia['veces_cerca_umbral'] += 1
        elif score_macro >= umbral_efectivo * self.NEAR_MISS_UMBRAL_PCT:  # 0.70
            near_miss = True
            tipo_near_miss = "CERCA_DEL_UMBRAL"
            detalle = {
                'score': score_macro,
                'umbral': umbral_efectivo,
                'porcentaje_umbral': round(score_macro / umbral_efectivo * 100, 1),
                'razon': f'Score al {round(score_macro / umbral_efectivo * 100, 0)}% del umbral',
                'rechazos': rechazos,
                'direccion': direction
            }
            state.metricas_dia['veces_cerca_umbral'] += 1
        if near_miss and tipo_near_miss:
            print(f"  [NEAR-MISS] {symbol} NEAR-MISS: {tipo_near_miss} | Score:{score_macro} Umbral:{umbral_efectivo} Dir:{direction}")
            await self.audit_logger.log_near_miss(
                symbol=symbol,
                tipo=tipo_near_miss,
                score_macro=score_macro,
                umbral=umbral_efectivo,
                direccion=direction,
                contexto={
                    'precio': i15.get('close'),
                    'rsi': i15.get('rsi'),
                    'adx': i15.get('adx'),
                    'atr': i15.get('atr'),
                    'macd_hist': i15.get('macd_hist'),
                    'volumen_ratio': i15.get('volume') / i15.get('volume_sma20', 1) if i15.get('volume_sma20') else 0,
                    'mfm_sma5': i15.get('mfm_sma5'),
                    'estado_maquina': state.estado,
                    'rechazos': rechazos,
                },
                detalle=detalle
            )

            if tipo_near_miss == "SCORE_PASA_OTRO_FILTRO_NO" and self.audit_logger:
                _regime_nm = self._determinar_regimen_4h(symbol)
                _ema200_nm = i15.get('ema200_15m')
                _price_nm = i15.get('close', 0)
                _ema200_dist_nm = ((_price_nm - _ema200_nm) / _ema200_nm) * 100.0 if _ema200_nm and _price_nm else 0.0
                _tipo_rechazo_nm = rechazos[0] if rechazos else 'SCORE_PASA_OTRO_FILTRO_NO'
                await self.audit_logger.iniciar_seguimiento_near_miss(
                    symbol=symbol,
                    score=score_macro,
                    umbral=umbral_efectivo,
                    direccion=direction,
                    precio=i15.get('close', 0),
                    filtros_rechazo=list(rechazos or []),
                    regime_4h=_regime_nm,
                    adx_15m=i15.get('adx'),
                    rsi_15m=i15.get('rsi'),
                    ema200_dist_pct=_ema200_dist_nm,
                    tipo_rechazo=_tipo_rechazo_nm,
                    contexto={
                        'tipo_near_miss': tipo_near_miss,
                        'rechazos': rechazos,
                        'adx': i15.get('adx'),
                        'atr': i15.get('atr'),
                        'macd_hist': i15.get('macd_hist'),
                        'rsi': i15.get('rsi'),
                        'volumen_ratio': i15.get('volume') / i15.get('volume_sma20', 1) if i15.get('volume_sma20') else 0,
                        'mfm_sma5': i15.get('mfm_sma5'),
                    }
                )

    def _evaluar_condiciones_macro(self, symbol: str, coin_cfg: dict, direction: str,
                                    trend_strength: str, price: float, adx: float,
                                    rsi: float, atr: float, macd_hist: float,
                                    macd_hist_prev: float, vol_ratio: float,
                                    mfm: float, mfm_sma5: float) -> tuple:
        """
        FASE 4.1: Cálculo de score macro, rechazos y umbrales.
        Extraído de evaluar_filtro_macro para reducir complejidad.
        """
        rechazos = []
        score_macro = 0
        umbral_entrada = 70
        umbral_mantenimiento = self.SCORE_MANTENIMIENTO_ARMED
        umbral_bloqueado = False

        _regime_4h = self._determinar_regimen_4h(symbol)
        # F3.1 (I61): regimen 5-estado para el bypass HARDCODEADO por regimen.
        # El alias _regime_4h se conserva solo para el bypass aprendido.
        # F13a.4: TRAP se trata como RANGE en logica 5-estado
        _regimen_actual = self._regimen_para_senales(symbol, 'RANGE')
        _i15_ctx = self.indicadores_15m.get(symbol, {})
        _ema200_15m = _i15_ctx.get('ema200_15m')
        _ema200_dist_pct = ((price - _ema200_15m) / _ema200_15m) * 100.0 if _ema200_15m and price else 0.0
        _atr_pct_15m = (atr / price * 100) if price > 0 else 0
        _feat_v11 = {}
        if self.learning_engine is not None:
            try:
                _feat_v11 = self.learning_engine.collector.ultima_fila(symbol)
            except Exception:
                _feat_v11 = {}
        _bypass_ctx = {
            # P2-1a: claves canónicas alineadas con near_miss_labels / _generar_bins_bypass
            'adx_15m': adx, 'rsi_15m': rsi, 'ema200_dist_pct': _ema200_dist_pct,
            'atr_pct_15m': _atr_pct_15m,
            'mfm': mfm, 'mfm_sma5': mfm_sma5,
            # F2.2 (I48): features v1.1 (para reglas minadas en F7)
            'er_15m': _feat_v11.get('er_15m'),
            'bb_width_pct_pct': _feat_v11.get('bb_width_pct_pct'),
            'atr_ratio_1m_15m': _feat_v11.get('atr_ratio_1m_15m'),
            'roc_4v_pct': _feat_v11.get('roc_4v_pct'),
            # alias heredados (compatibilidad con reglas pre-fix con claves sin sufijo)
            'adx': adx, 'rsi': rsi, 'atr_pct': _atr_pct_15m,
        }

        # F3.1: bypass hardcodeado por regimen (I58/I59/I60). Gana al aprendido.
        _BYPASS_BY_REGIMEN = {
            'PANIC': {'RSI_EXTREMO', 'ATR_COMPRIMIDO', 'MFM_BAJO',
                      'VOLUMEN_BAJO', 'MACD_EXPLOSIVO'},
            'TREND_DOWN': {'RSI_EXTREMO', 'ATR_COMPRIMIDO', 'MFM_BAJO'},
            'TREND_UP': {'RSI_EXTREMO', 'ATR_COMPRIMIDO', 'MFM_BAJO'},
        }

        def _tal_vez_rechazar(codigo, mensaje, condicion):
            if not condicion:
                return
            if codigo in _BYPASS_BY_REGIMEN.get(_regimen_actual, set()):
                print(f"  [BYPASS-REGIMEN] {symbol} {codigo} ignorado "
                      f"(regimen {_regimen_actual})")
                return
            if (self.learning_engine is not None and
                    getattr(CONFIG, 'learning_bypass_mode', 'OFF') != 'OFF'):
                bypass_ok = self.learning_engine.evaluar_bypass(
                    symbol=symbol, direction=direction, regime=_regime_4h,
                    rejected_filter=codigo, context=_bypass_ctx)
                if bypass_ok:
                    return
            rechazos.append(mensaje)

        adx_techo = coin_cfg['adx_reject']
        mfm_umb = coin_cfg['mfm_umbral']
        adx_min = self._calcular_adx_min(symbol)

        # ADX scoring (FASE 1.1 adaptativo)
        if adx is None or np.isnan(adx) or adx > adx_techo:
            _tal_vez_rechazar("ADX_EXTREMO", f"ADX extremo (>{adx_techo}): {adx:.1f}", True)
            umbral_entrada = self.UMBRAL_BLOQUEADO_ADX_EXTREMO
            umbral_mantenimiento = self.UMBRAL_BLOQUEADO_ADX_EXTREMO
            umbral_bloqueado = True
        elif adx < adx_min - 2:
            _tal_vez_rechazar("ADX_EXTREMO", f"ADX sin tendencia (<{adx_min - 2:.0f}): {adx:.1f}", True)
            umbral_entrada = self.UMBRAL_BLOQUEADO_ADX_BAJO
            umbral_mantenimiento = self.UMBRAL_BLOQUEADO_ADX_BAJO
            umbral_bloqueado = True
        elif adx < adx_min + 3:
            score_macro += 10
            umbral_entrada = 75
        elif 25 <= adx <= 35:
            score_macro += 25
            umbral_entrada = 70
        else:
            score_macro += 15
            umbral_entrada = 65

        # RSI direccional (FASE 1.2) — FASE 2.5: No sumar puntos en NEUTRAL
        if direction == 'NEUTRAL':
            # RSI es irrelevante para grid neutral; no suma ni resta
            pass
        elif direction == 'SHORT':
            decision, razon = self.evaluar_rsi_oxigeno(rsi, direction, adx, trend_strength)
            if decision == "PERMITIR":
                score_macro += 20
            else:
                _tal_vez_rechazar("RSI_EXTREMO", razon, True)
        elif direction == 'LONG':
            decision, razon = self.evaluar_rsi_oxigeno(rsi, direction, adx, trend_strength)
            if decision == "PERMITIR":
                score_macro += 20
            else:
                # I7 (ruta A): misma ruta de codigo que SHORT para que el
                # bypass por regimen/aprendido tambien aplique en LONG.
                _tal_vez_rechazar("RSI_EXTREMO", razon, True)
        else:
            rechazos.append("Direccion NEUTRAL")

        # ATR scoring
        atr_pct = (atr / price) * 100 if price > 0 else 0
        if atr_pct < CONFIG.atr_min_pct:
            _tal_vez_rechazar("ATR_COMPRIMIDO", f"ATR bajo: {atr_pct:.3f}%", True)
        elif atr_pct > CONFIG.atr_max_pct:
            _tal_vez_rechazar("ATR_COMPRIMIDO", f"ATR alto: {atr_pct:.3f}%", True)
        else:
            score_macro += 15

        # MACD scoring
        hist_magnitude_pct = abs(macd_hist) / price * 100 if price > 0 else 0
        atr_pct_safe = atr_pct if atr_pct > 0 else 0.01
        if hist_magnitude_pct > CONFIG.macd_danger_threshold * atr_pct_safe:
            _tal_vez_rechazar("MACD_EXPLOSIVO", f"MACD explosivo: {hist_magnitude_pct:.3f}%", True)
        elif hist_magnitude_pct > CONFIG.macd_stable_threshold * atr_pct_safe:
            score_macro += 10
        else:
            score_macro += 15

        # Volumen dinámico condicional (FASE 5.6)
        atr_historico_hoy = self._atr15m_historico.get(symbol, [])
        atr_percentil_umbral = np.percentile(atr_historico_hoy, CONFIG.volumen_bypass_atr_percentil) if len(atr_historico_hoy) >= 10 else float('inf')
        atr_en_percentil_75 = atr >= atr_percentil_umbral and len(atr_historico_hoy) >= 10

        macd_confirma_direccion = False
        if direction == 'SHORT' and macd_hist < 0 and macd_hist < macd_hist_prev:
            macd_confirma_direccion = True
        elif direction == 'LONG' and macd_hist > 0 and macd_hist > macd_hist_prev:
            macd_confirma_direccion = True

        conviccion_alta = (
            score_macro >= umbral_entrada + CONFIG.volumen_bypass_score_extra and
            adx > CONFIG.volumen_bypass_adx_min and
            macd_confirma_direccion and
            direction != 'NEUTRAL'
        )

        bypass_volumen = conviccion_alta or atr_en_percentil_75
        bypass_razon = None

        if bypass_volumen:
            if conviccion_alta and atr_en_percentil_75:
                bypass_razon = f"Conviccion Alta + ATR p75 | Score:{score_macro}>={umbral_entrada + CONFIG.volumen_bypass_score_extra} ADX:{adx:.1f}>{CONFIG.volumen_bypass_adx_min}"
            elif conviccion_alta:
                bypass_razon = f"Conviccion Alta | Score:{score_macro}>={umbral_entrada + CONFIG.volumen_bypass_score_extra} ADX:{adx:.1f}>{CONFIG.volumen_bypass_adx_min}"
            else:
                bypass_razon = f"ATR percentil {CONFIG.volumen_bypass_atr_percentil:.0f} | ATR:{atr:.6f} >= p{CONFIG.volumen_bypass_atr_percentil:.0f}:{atr_percentil_umbral:.6f}"
            print(f"  [BYPASS] {symbol} BYPASS VOLUMEN — {bypass_razon}")

        volume_threshold = self._get_volume_threshold(symbol)

        if not bypass_volumen:
            if vol_ratio >= volume_threshold:
                mfm_alineado = False
                if direction == 'SHORT' and mfm_sma5 < -mfm_umb:
                    mfm_alineado = True
                    score_macro += CONFIG.mfm_bonus_alineado
                    print(f"  [VOLUMEN] {symbol} Volumen+MFM alineado SHORT | mfm={mfm_sma5:.3f} (umbral: {mfm_umb}) | +{CONFIG.mfm_bonus_alineado}pts")
                elif direction == 'LONG' and mfm_sma5 > mfm_umb:
                    mfm_alineado = True
                    score_macro += CONFIG.mfm_bonus_alineado
                    print(f"  [VOLUMEN] {symbol} Volumen+MFM alineado LONG | mfm={mfm_sma5:.3f} (umbral: {mfm_umb}) | +{CONFIG.mfm_bonus_alineado}pts")
                else:
                    mfm_fuerza = abs(mfm_sma5)
                    if mfm_fuerza >= 0.5:
                        penalizacion = 7
                    elif mfm_fuerza >= 0.3:
                        penalizacion = 5
                    elif mfm_fuerza >= 0.1:
                        penalizacion = 3
                    else:
                        penalizacion = 0

                    # FASE 4.2: Tope de penalización por perfil
                    perfil_max = coin_cfg.get('mfm_penalizacion_max', 5)
                    if penalizacion > perfil_max:
                        penalizacion = perfil_max

                    if adx > 40:
                        penalizacion = penalizacion // 2

                    if direction == "NEUTRAL":
                        penalizacion = 0

                    score_macro -= penalizacion
                    if penalizacion > 0:
                        _tal_vez_rechazar("MFM_BAJO", f"MFM contradictorio: mfm={mfm_sma5:.3f} vs {direction} (-{penalizacion}pts)", True)
                        print(f"  [MFM] {symbol} Volumen+MFM CONTRADICTORIO | mfm={mfm_sma5:.3f} vs {direction} | -{penalizacion}pts")
                    else:
                        _tal_vez_rechazar("MFM_BAJO", f"MFM contradictorio débil: mfm={mfm_sma5:.3f} vs {direction}", True)
                        print(f"  [MFM] {symbol} Volumen+MFM CONTRADICTORIO débil | mfm={mfm_sma5:.3f} vs {direction} | sin penalización")
            else:
                _tal_vez_rechazar("VOLUMEN_BAJO", f"Volumen bajo: {vol_ratio:.1%} (umbral: {volume_threshold})", True)
        else:
            score_macro += CONFIG.mfm_bonus_alineado
            print(f"  [VOLUMEN] {symbol} Volumen BYPASS (+{CONFIG.mfm_bonus_alineado}pts) | {bypass_razon}")

        score_macro = max(0, min(100, score_macro))
        return score_macro, rechazos, umbral_entrada, umbral_mantenimiento, umbral_bloqueado


    async def _evaluar_transicion_neutral_grid(self, symbol: str, state: SignalState,
                                                direction: str, score_macro: int,
                                                umbral_entrada: int, i15: dict,
                                                price: float, coin_cfg: dict,
                                                direccion_confianza: str = 'NINGUNA') -> bool:
        """
        FASE 4.1: Evalúa entrada y salida del estado NEUTRAL_GRID.
        Retorna True si entró a NEUTRAL_GRID (el flujo principal debe detenerse).
        """
        # P0-I.2: si el límite diario está latcheado, no entrar a NEUTRAL_GRID.
        # Evita que el dashboard muestre grids que el executor va a rechazar.
        _ex = getattr(self, 'executor', None)
        if (_ex is not None and hasattr(_ex, '_limite_perdida_alcanzado_hoy')
                and _ex._limite_perdida_alcanzado_hoy()):
            if state.estado == 'NEUTRAL_GRID':
                state.estado = 'MONITOREO'
                state.neutral_grid_timestamp = 0
                state.grid_params_neutral = None
            return False

        entro_neutral_grid = False

        # V7.2: Puerta propia del grid neutral. Las 5 condiciones de evaluar_grid_neutro
        # ya definen "mercado en rango" (ADX<22, RSI medio, ATR moderado, precio pegado
        # a EMA50, MACD plano). La dirección EMA solo bloquea si hay tendencia REAL
        # confirmada por 4h (ALTA). Restaura el hábitat neutral que CR1 estrechó.
        # (Alternativa más estricta: direccion_confianza in ('NINGUNA', 'BAJA'))
        regimen_neutral = direccion_confianza != 'ALTA'
        if regimen_neutral and CONFIG.grid_neutral_enabled:
            cb_bloquea_grid = (
                CONFIG.circuit_breaker_afecta_grid_neutral and
                state.circuit_breaker_activo
            )
            if cb_bloquea_grid:
                print(f"  [NEUTRAL_GRID] {symbol} Grid neutral BLOQUEADO por Circuit Breaker activo")
            else:
                # Cooldown de 5 minutos para rechazos de grid neutral (evita spam de logs)
                ahora_ts = int(datetime.now(pytz.UTC).timestamp())
                if state.neutral_grid_last_rechazo_ts > 0 and (ahora_ts - state.neutral_grid_last_rechazo_ts) < 300:
                    return False

                entrar_grid, razon_grid = self.evaluar_grid_neutro(symbol, i15)
                if not entrar_grid:
                    state.neutral_grid_last_rechazo_ts = ahora_ts
                    # F5.3/I77: label de squeeze para el learning (F7)
                    if 'SQUEEZE' in razon_grid and self.audit_logger:
                        try:
                            _ema200_sq = i15.get('ema200_15m')
                            await self.audit_logger.iniciar_seguimiento_near_miss(
                                symbol=symbol, score=score_macro,
                                umbral=umbral_entrada if umbral_entrada > 0 else 70,
                                direccion='NEUTRAL', precio=price,
                                filtros_rechazo=[razon_grid],
                                contexto={
                                    'tipo': 'COMPRESION_SQUEEZE',
                                    'razon': razon_grid,
                                    'timestamp_15m': i15.get('timestamp', 0),
                                },
                                regime_4h=self._determinar_regimen_4h(symbol),
                                adx_15m=i15.get('adx'),
                                rsi_15m=i15.get('rsi'),
                                ema200_dist_pct=(
                                    ((price - _ema200_sq) / _ema200_sq) * 100.0
                                    if _ema200_sq and price else 0.0),
                                tipo_rechazo='COMPRESION_SQUEEZE')
                        except Exception as e_nm_sq:
                            print(f"  [F5.3] near-miss SQUEEZE {symbol}: {e_nm_sq}")
                    return False

                if entrar_grid and state.estado != 'NEUTRAL_GRID':
                    # ═════════════════════════════════════════════════════════════════
                    # FIX V6.1: Eliminado fallback tóxico. Si el motor rechaza, respetamos.
                    # ═════════════════════════════════════════════════════════════════
                    i15_gp = self.indicadores_15m.get(symbol, {})
                    i4h_gp = self.indicadores_4h.get(symbol, {})
                    atr_gp = i15_gp.get('atr', price * 0.01)
                    grid_params, gp_rechazos = self.calcular_parametros_grid_blindado(
                        price=price, direction='NEUTRAL', atr=atr_gp, i15=i15_gp, i4h=i4h_gp,
                        symbol=symbol, state=state
                    )

                    if not grid_params:
                        causas = '; '.join(gp_rechazos) if gp_rechazos else 'Parámetros no rentables (ATR bajo / capital insuficiente / fees > step)'
                        print(f"  [NEUTRAL_GRID] {symbol} RECHAZADO: {causas}")

                        # Notificación Telegram con causa real
                        notifier = getattr(self, 'notifier', None)
                        if notifier:
                            # FIX: Escapar HTML para evitar error de parseo en Telegram
                            causas_escaped = causas.replace("<", "&lt;").replace(">", "&gt;")
                            
                            await notifier.enviar_telegram(
                                f"❌ <b>GRID NEUTRAL RECHAZADO — {symbol}</b>\n"
                                f"<i>Causas:</i> <code>{causas_escaped}</code>\n"
                                f"Precio: ${price:.4f} | ATR: {atr_gp:.6f}\n"
                                f"El bot permanece en MONITOREO."
                            )

                        # Auditoría del rechazo
                        if self.audit_logger:
                            await self.audit_logger.log_evento_grid_simulacion(
                                symbol=symbol,
                                tipo='NEUTRAL_GRID_ABORT',
                                grid_id=0,
                                evento_simulacion={
                                    'razon': 'rechazo_parametros',
                                    'causas': gp_rechazos,
                                    'precio': price,
                                    'atr': atr_gp
                                },
                                pnl_acumulado=0.0
                            )
                        return False  # No entrar a NEUTRAL_GRID
                    
                    # ═════════════════════════════════════════════════════════════════
                    # Solo ahora cambiar estado (tenemos parámetros garantizados)
                    # ═════════════════════════════════════════════════════════════════
                    state.filtro_macro_aprobado = False
                    state.direccion_filtro = None
                    state.score_bajo_desde = None
                    state._prev_filtro_aprobado = False
                    state.neutral_grid_dir_consec = 0
                    state.neutral_grid_dir_previa = 'NEUTRAL'
                    state.estado = 'NEUTRAL_GRID'
                    state.neutral_grid_timestamp = int(datetime.now(pytz.UTC).timestamp())
                    print(f"  [NEUTRAL_GRID] {symbol} -> NEUTRAL_GRID | {razon_grid} | Dir: {direction} ({direccion_confianza})")

                    state.grid_params_neutral = grid_params

                    # V7.1 FASE 4: Debounce — evitar spam de CREAR_GRID al executor
                    ahora = time.time()
                    if symbol in self._grid_pending_creation:
                        tiempo_desde_ultimo = ahora - self._grid_pending_creation[symbol]
                        if tiempo_desde_ultimo < 60:
                            print(f"  ⚠️ [V7.1] {symbol} Debounce CREAR_GRID: {tiempo_desde_ultimo:.0f}s < 60s. No se reenvía.")
                            # No retornamos False para no romper el flujo, solo no enviamos al executor
                            # El estado ya cambió a NEUTRAL_GRID, eso es correcto
                        else:
                            self._grid_pending_creation[symbol] = ahora
                            # FASE 4: Grid neutral ejecutado por executor, no por simulador async
                            if hasattr(self, 'executor') and self.executor:
                                try:
                                    await self.executor.queue.put({
                                        'tipo': 'CREAR_GRID',
                                        'symbol': symbol,
                                        'direction': 'NEUTRAL',
                                        'params': grid_params,
                                        'price': price
                                    })
                                    print(f"  [FASE 4] {symbol} Grid NEUTRAL enviado al executor")
                                except Exception as e:
                                    print(f"  ⚠️ [FASE 4] Error enviando grid neutral al executor: {e}")
                    else:
                        self._grid_pending_creation[symbol] = ahora
                        # FASE 4: Grid neutral ejecutado por executor, no por simulador async
                        if hasattr(self, 'executor') and self.executor:
                            try:
                                await self.executor.queue.put({
                                    'tipo': 'CREAR_GRID',
                                    'symbol': symbol,
                                    'direction': 'NEUTRAL',
                                    'params': grid_params,
                                    'price': price
                                })
                                print(f"  [FASE 4] {symbol} Grid NEUTRAL enviado al executor")
                            except Exception as e:
                                print(f"  ⚠️ [FASE 4] Error enviando grid neutral al executor: {e}")

                    if self.audit_logger:
                        await self.audit_logger.log_cambio_estado(
                            symbol=symbol,
                            de=state._prev_estado if state._prev_estado != 'NEUTRAL_GRID' else 'MONITOREO',
                            a='NEUTRAL_GRID',
                            direccion='NEUTRAL',
                            score_macro=score_macro,
                            contexto_macro={
                                "precio": price,
                                "adx": i15.get('adx'),
                                "rsi": i15.get('rsi'),
                                "atr": i15.get('atr'),
                                "macd_hist": i15.get('macd_hist'),
                                "ema200_15m": i15.get('ema200_15m'),
                                "ema50_15m": i15.get('ema50_15m'),
                                "volumen_ratio": i15.get('volume') / i15.get('volume_sma20', 1) if i15.get('volume_sma20') else 0,
                                "mfm_sma5": i15.get('mfm_sma5'),
                                "score_macro": score_macro,
                                "umbral_entrada": umbral_entrada,
                                "direccion_detectada": direction,
                                "grid_params": grid_params,
                                "categoria": coin_cfg.get('category', 'default')
                            }
                        )
                        state._prev_estado = 'NEUTRAL_GRID'
                        
                    await self.emitir_alerta(symbol, 'NEUTRAL_GRID', 'NEUTRAL', score_macro, [], grid_params, price)
                    entro_neutral_grid = True
                    
        if state.estado == 'NEUTRAL_GRID' and direction != 'NEUTRAL':
            if state.neutral_grid_dir_previa == direction:
                state.neutral_grid_dir_consec += 1
            else:
                state.neutral_grid_dir_consec = 1
                state.neutral_grid_dir_previa = direction

            if state.neutral_grid_dir_consec >= 2:
                state.estado = 'MONITOREO'
                state.neutral_grid_timestamp = 0

                if self.audit_logger:
                    await self.audit_logger.log_cambio_estado(
                        symbol=symbol,
                        de='NEUTRAL_GRID',
                        a='MONITOREO',
                        direccion=direction,
                        score_macro=state.score_macro_actual,
                        contexto_macro={
                            "precio": self.indicadores_1m.get(symbol, {}).get('close', price),
                            "razon": "direccion_detectada_2velas",
                            "nueva_direccion": direction
                        }
                    )
                    state._prev_estado = 'MONITOREO'
                    
                state.grid_params_neutral = None
                state.neutral_grid_dir_consec = 0
                if self.audit_logger:
                    await self.audit_logger.log_evento_grid_simulacion(
                        symbol=symbol, tipo='NEUTRAL_GRID_ABORT', grid_id=0,
                        evento_simulacion={'razon': 'direccion_detectada_2velas', 'nueva_direccion': direction},
                        pnl_acumulado=0.0
                    )
                await self._enviar_aborto_seguro(symbol, 'direccion_detectada_2velas')
                print(f"  [NEUTRAL_GRID] {symbol} -> MONITOREO (direccion {direction} confirmada x2)")
            else:
                print(f"  [NEUTRAL_GRID] {symbol} Dir {direction} ({state.neutral_grid_dir_consec}/2 velas)")

        return entro_neutral_grid    
    # ═══════════════════════════════════════════════════════════════════════════════
    # CR1 FASE 1: DIRECCIÓN CON FALLBACK PROGRESIVO (desacoplada de 4h)
    # ═══════════════════════════════════════════════════════════════════════════════

    def _determinar_direccion(self, price: float, ema15: float, ema50: float,
                              ema4h: Optional[float], i4h_disponible: bool) -> Tuple[str, str]:
        """
        CR1 FIX: Determina dirección con fallback progresivo.

        Niveles de confianza:
        - ALTA: 4h + 50m alineados (EMA200 15m es refuerzo, no requisito)
        - MEDIA: 15m + 50m alineados (sin 4h)
        - BAJA: Solo 15m (sin 50m ni 4h)
        - NEUTRAL: Sin alineación
        """
        trend_threshold_15m = ema15 * 0.002
        trend_threshold_50 = ema50 * 0.002 if ema50 else trend_threshold_15m

        # Nivel 1: Con 4h (ALTA confianza)
        if i4h_disponible and ema4h:
            trend_threshold_4h = ema4h * 0.02

            if ema50:
                # V7.2: EMA200 15m ya no es requisito para ALTA (endurecimiento no
                # planificado de CR1). 4h + EMA50 alineados = criterio original.
                if (price > ema4h + trend_threshold_4h and
                    price > ema50 + trend_threshold_50):
                    return 'LONG', 'ALTA'
                elif (price < ema4h - trend_threshold_4h and
                      price < ema50 - trend_threshold_50):
                    return 'SHORT', 'ALTA'
            else:
                if (price > ema4h + trend_threshold_4h and
                    price > ema15 + trend_threshold_15m):
                    return 'LONG', 'ALTA'
                elif (price < ema4h - trend_threshold_4h and
                      price < ema15 - trend_threshold_15m):
                    return 'SHORT', 'ALTA'

        # Nivel 2: Sin 4h, con 50m (MEDIA confianza)
        if ema50:
            if (price > ema50 + trend_threshold_50 and
                price > ema15 + trend_threshold_15m):
                return 'LONG', 'MEDIA'
            elif (price < ema50 - trend_threshold_50 and
                  price < ema15 - trend_threshold_15m):
                return 'SHORT', 'MEDIA'

        # Nivel 3: Solo 15m (BAJA confianza) — nunca bloquea
        if price > ema15 + trend_threshold_15m * 2:
            return 'LONG', 'BAJA'
        elif price < ema15 - trend_threshold_15m * 2:
            return 'SHORT', 'BAJA'

        return 'NEUTRAL', 'NINGUNA'

    def _regimen_para_senales(self, symbol: str, default: str = 'RANGE') -> str:
        """F13a.4: TRAP es diagnostico; en 5-estado se trata como RANGE.

        Para alias (bypass/near_miss) `to_alias` ya mapea TRAP->NEUTRAL.
        """
        if self.learning_engine is None:
            return default
        try:
            reg = self.learning_engine.regime_cls.regimen_actual.get(
                symbol, default)
        except Exception:
            return default
        return 'RANGE' if reg == 'TRAP' else reg

    def _determinar_regimen_4h(self, symbol: str) -> str:
        """F2.2 (I49): wrapper -> alias del RegimeClassifier unificado.

        Fallback al regimen 4h por EMAs si no hay learning_engine o si el
        regimen aun es UNKNOWN (primeras velas tras arranque).
        """
        if self.learning_engine is not None:
            try:
                _reg = self.learning_engine.regime_cls.regimen_actual.get(symbol)
                if _reg and _reg != 'UNKNOWN':
                    return self.learning_engine.regime_cls.to_alias(_reg)
            except Exception:
                pass
        i4h = self.indicadores_4h.get(symbol, {})
        if not i4h:
            return 'NEUTRAL'
        ema50 = i4h.get('ema50_4h')
        ema200 = i4h.get('ema200_4h')
        price = i4h.get('close')
        if ema50 is None or ema200 is None or price is None:
            return 'NEUTRAL'
        if price > ema50 > ema200:
            return 'BULLISH'
        elif price < ema50 < ema200:
            return 'BEARISH'
        return 'NEUTRAL'

    def _trend_strength_from_adx(self, adx: float, direction: str) -> str:
        """CR1: Determina fuerza de tendencia solo con ADX (sin depender de 4h)."""
        if direction == 'NEUTRAL':
            return "NEUTRAL"

        if adx > 30:
            return f"{direction}_FUERTE"
        elif adx > 20:
            return f"{direction}_MODERADA"
        else:
            return f"{direction}_DEBIL"

    def _ajustar_score_por_confianza(self, score_macro: int, confianza: str) -> int:
        """
        CR1 FIX: Ajustar score según confianza de la dirección.
        Sin 4h, el score requiere más confirmación para compensar.
        """
        ajustes = {
            'ALTA': 0,
            'MEDIA': -5,
            'BAJA': -10,
            'NINGUNA': -20
        }
        return max(0, score_macro + ajustes.get(confianza, -20))

    async def _loguear_y_auditar_macro_cr1(self, symbol: str, state: SignalState,
                                        score_macro: int, score_ajustado: int, score_minimo: int,
                                        rechazos: list, direction: str,
                                        direccion_confianza: str,
                                        filtro_aprobado: bool, umbral_entrada: int,
                                        umbral_bloqueado: bool, adx: float,
                                        i15: dict, entro_neutral_grid: bool,
                                        trend_strength: str, coin_cfg: dict,
                                        i4h_disponible: bool):
        """
        CR1: Logs, near-misses, auditoría, métricas diarias y trackeo de precio.
        Incluye logging de confianza direccional y fallback 4h.
        """
        if entro_neutral_grid:
            return

        for r in rechazos:
            tipo = r.split(':')[0] if ':' in r else r
            state.metricas_dia['rechazos_frecuentes'][tipo] = state.metricas_dia['rechazos_frecuentes'].get(tipo, 0) + 1

        # V7.2: La pausa/despausa mide actividad (score crudo), no calidad de señal.
        # La penalización por confianza solo aplica a la aprobación del filtro.
        await self._evaluar_despausa_automatica(symbol, state, score_macro)

        if state.moneda_pausada and not state.moneda_pausada_manual:
            state.filtro_macro_aprobado = False
            await self._log_continuo(symbol, i15)
            await self._evaluar_near_misses(symbol, score_ajustado, score_minimo, rechazos, direction, filtro_aprobado)
            return

        if state.estado == 'NEUTRAL_GRID':
            state.score_bajo_desde = None
        elif score_macro < 50:  # V7.2: crudo, no ajustado
            if state.score_bajo_desde is None:
                state.score_bajo_desde = int(datetime.now(pytz.UTC).timestamp())
            else:
                segundos_bajo = int(datetime.now(pytz.UTC).timestamp()) - state.score_bajo_desde
                if segundos_bajo > CONFIG.pausa_inactividad_horas * 3600 and not state.moneda_pausada:
                    state.moneda_pausada = True
                    state.moneda_pausada_razon = f"Score < 50 durante {segundos_bajo/60:.0f}min"
                    state.moneda_pausada_timestamp = int(datetime.now(pytz.UTC).timestamp())
                    print(f"  [PAUSA] {symbol} AUTO-PAUSADA por inactividad | {state.moneda_pausada_razon}")
        else:
            state.score_bajo_desde = None

        await self._log_continuo(symbol, i15)
        await self._evaluar_near_misses(symbol, score_ajustado, score_minimo, rechazos, direction, filtro_aprobado)

        if self.audit_logger:
            estado_previo = state._prev_filtro_aprobado
            if estado_previo != state.filtro_macro_aprobado:
                umbral_legible = self._umbral_a_string(score_minimo)
                umbral_real = umbral_entrada if not umbral_bloqueado else (
                    75 if adx < 25 else 70 if adx <= 35 else 65
                )

                contexto_macro = {
                    'precio': i15.get('close'),
                    'rsi': i15.get('rsi'),
                    'adx': adx,
                    'atr': i15.get('atr'),
                    'ema200_15m': i15.get('ema200_15m'),
                    'ema50_15m': i15.get('ema50_15m'),
                    'macd_hist': i15.get('macd_hist'),
                    'volumen_ratio': i15.get('volume') / i15.get('volume_sma20', 1) if i15.get('volume_sma20') else 0,
                    'mfm_sma5': i15.get('mfm_sma5'),
                    'direccion': direction,
                    'direccion_confianza': direccion_confianza,
                    'i4h_disponible': i4h_disponible,
                    'score_macro': score_macro,
                    'score_ajustado': score_ajustado,
                    'umbral_aplicado': umbral_legible,
                    'umbral_real': umbral_real,
                    'umbral_bloqueado': umbral_bloqueado,
                    'estado_maquina': state.estado,
                    'pausa_auto': state.moneda_pausada,
                    'pausa_manual': state.moneda_pausada_manual,
                    'trend_strength': trend_strength,
                    'atr_percentil': self._get_atr_percentil(symbol),
                    'categoria': coin_cfg.get('category', 'default'),
                    'adx_reject_aplicado': coin_cfg.get('adx_reject'),
                    'mfm_umbral_aplicado': coin_cfg.get('mfm_umbral'),
                    'grid_timeout_aplicado': coin_cfg.get('grid_timeout'),
                    'volume_threshold_aplicado': coin_cfg.get('volume_threshold'),
                }
                await self.audit_logger.log_cambio_estado(
                    symbol=symbol,
                    de='FILTRO_RECHAZADO' if not estado_previo else 'FILTRO_APROBADO',
                    a='FILTRO_APROBADO' if state.filtro_macro_aprobado else 'FILTRO_RECHAZADO',
                    direccion=state.direccion_filtro or state.direccion_ultima_valida,
                    contexto_macro=contexto_macro,
                    score_macro=score_ajustado
                )
                state._prev_filtro_aprobado = state.filtro_macro_aprobado

        # CR1: Log con información de confianza
        if filtro_aprobado:
            mfm_str = f" | MFM={i15.get('mfm_sma5', 0):.3f}" if i15.get('mfm_sma5', 0) != 0 else ""
            umbral_str = self._umbral_a_string(score_minimo)
            confianza_str = f"[{direccion_confianza}]" if direccion_confianza != 'ALTA' else ""
            i4h_str = "(4h✓)" if i4h_disponible else "(4h✗)"
            print(f"  [FILTRO] {symbol} Filtro Macro OK {i4h_str} {confianza_str} ({direction}) | "
                  f"Score: {score_macro}->{score_ajustado} | Umbral: {umbral_str} | "
                  f"RSI: {i15.get('rsi', 0):.1f} | ADX: {adx:.1f}{mfm_str}")
        else:
            if state.estado == 'ARMED':
                print(f"  [FILTRO] {symbol} Filtro Macro ROTO | Rechazos: {rechazos[:2]} | "
                      f"Score: {score_macro}->{score_ajustado} (conf:{direccion_confianza}) | "
                      f"Umbral: {self._umbral_a_string(score_minimo)}")
            elif state.estado in ('MONITOREO',):
                if score_ajustado > 40:
                    i4h_str = "4h✓" if i4h_disponible else "4h✗"
                    print(f"  [FILTRO] {symbol} Filtro Macro NO apto [{i4h_str}] | "
                          f"Score: {score_macro}->{score_ajustado} (conf:{direccion_confianza}) | {rechazos[:1]}")

        if self.audit_logger:
            i1m_nm = self.indicadores_1m.get(symbol, {})
            ts_nm = i1m_nm.get('timestamp')
            if ts_nm:
                ts = datetime.fromtimestamp(ts_nm / 1000, tz=pytz.UTC) if ts_nm > 1e12 else datetime.now(pytz.UTC)
            else:
                ts = datetime.now(pytz.UTC)
            await self.audit_logger.trackear_precio_near_miss(symbol, i1m_nm.get('close', i15.get('close', 0)), ts)


    async def evaluar_filtro_macro(self, symbol: str):
        """
        CR1 FIX: Filtro macro desacoplado de dirección 4h.

        FASE 1: Calcular score con indicadores disponibles (siempre 15m)
        FASE 2: Determinar dirección con lo que haya (15m → 50m → 4h fallback)
        FASE 3: Aplicar filtros direccionales con score ajustado por confianza
        """
        i15 = self.indicadores_15m.get(symbol)
        i4h = self.indicadores_4h.get(symbol)
        state = self.states[symbol]

        if state.estado == 'NEUTRAL_GRID':
            return

        coin_cfg = get_coin_config(symbol)

        if state.moneda_pausada_manual:
            print(f"  [BLOQUEO] {symbol} PAUSA MANUAL activa — filtro no evaluado")
            state.filtro_macro_aprobado = False
            await self._log_continuo(symbol, i15 or {})
            await self._evaluar_near_misses(symbol, 0, 0, [], None, False)
            return

        # CR1: Ya NO bloqueamos por falta de i4h. Solo i15 es obligatorio.
        if not i15:
            print(f"  [CR1] {symbol} i15 faltante — filtro no evaluable")
            state.filtro_macro_aprobado = False
            await self._log_continuo(symbol, {})
            await self._evaluar_near_misses(symbol, 0, 0, [], None, False)
            return

        required_15m = ['rsi', 'adx', 'atr', 'ema200_15m', 'macd_hist',
                        'macd_hist_prev', 'volume', 'volume_sma20']
        faltantes_15m = [k for k in required_15m if i15.get(k) is None]
        if faltantes_15m:
            print(f"  [CR1] {symbol} Campos 15m faltantes: {faltantes_15m}")
            state.filtro_macro_aprobado = False
            await self._log_continuo(symbol, i15)
            await self._evaluar_near_misses(symbol, 0, 0, [], None, False)
            return

        # CR1: i4h es opcional. No bloqueamos por ema200_4h faltante.
        i4h_disponible = i4h is not None and i4h.get('ema200_4h') is not None

        price = i15['close']
        ema15 = i15['ema200_15m']
        atr = i15['atr']
        adx = i15['adx']
        rsi = i15['rsi']
        macd_hist = i15['macd_hist']
        macd_hist_prev = i15['macd_hist_prev']
        vol_ratio = i15['volume'] / i15['volume_sma20'] if i15['volume_sma20'] > 0 else 0
        mfm = i15.get('mfm_15m', 0.0)
        mfm_sma5 = i15.get('mfm_sma5', 0.0)
        ema50 = i15.get('ema50_15m') or i15.get('ema25_15m', ema15)
        ema4h = i4h.get('ema200_4h') if i4h else None

        # CR1 FASE 2: DIRECCIÓN (4h disponible → refinado, no disponible → 15m proxy)
        direction, direccion_confianza = self._determinar_direccion(
            price=price, ema15=ema15, ema50=ema50, ema4h=ema4h, i4h_disponible=i4h_disponible
        )

        # CR1: trend_strength basado solo en ADX + dirección (sin depender de 4h)
        trend_strength = self._trend_strength_from_adx(adx, direction)

        # BLOQUE 1: CÁLCULO DE SCORE Y RECHAZOS
        score_macro, rechazos, umbral_entrada, umbral_mantenimiento, umbral_bloqueado = self._evaluar_condiciones_macro(
            symbol, coin_cfg, direction, trend_strength, price, adx, rsi, atr,
            macd_hist, macd_hist_prev, vol_ratio, mfm, mfm_sma5
        )

        # CR1 FASE 2.2: Ajustar score por nivel de confianza direccional
        score_ajustado = self._ajustar_score_por_confianza(score_macro, direccion_confianza)

        # ── LEARNING ENGINE Fase 4 — SHADOW serving (no toca decisiones) ──────
        # Solo log + predictions_log. En ACTIVE el refusal vive en _procesar_disparo
        # (corrección C-3: antes de mutar state).
        if (self.learning_engine is not None and
                getattr(CONFIG, 'learning_apply_mode', 'OFF') in ('SHADOW', 'ACTIVE') and
                direction != 'NEUTRAL'):
            try:
                _perfil = await self.learning_engine.get_perfil(symbol)
                if _perfil:
                    _feats = {'regime': self._regimen_para_senales(symbol, 'RANGE'),
                              'rsi_15m': i15.get('rsi'), 'adx_15m': i15.get('adx'),
                              'mfm_15m': i15.get('mfm_15m'), 'mfm_sma5': i15.get('mfm_sma5'),
                              'macd_hist': i15.get('macd_hist')}
                    _prob = self.learning_engine.compute_confidence(_perfil, direction, _feats)
                    _reg = _perfil.get('perfil', {}).get('por_regimen', {}).get(_feats['regime'], {})
                    _top = (_reg.get('patrones') or [{}])[0]
                    print(f"  🧠 [LEARN-{getattr(CONFIG, 'learning_apply_mode', 'OFF')}] "
                          f"{symbol} {direction} | prob={_prob:.3f} | "
                          f"patrón top: {_top.get('feature', '—')} {_top.get('bucket', '')} "
                          f"→ {_top.get('label_objetivo', '—')} "
                          f"(lift {_top.get('lift', '—')}, n={_top.get('n', '—')})")
                    # F12.15 (plan v7) - B10: el preview SHADOW debe usar el
                    # MISMO umbral que ACTIVE (adapter/config), no 0.35 fijo.
                    try:
                        from coin_config_adapter import get_coin_config as _gcc_sh
                        _umbral_sh = _gcc_sh(symbol).get(
                            'learning_refusal_threshold',
                            CONFIG.learning_refusal_threshold)
                    except Exception:
                        _umbral_sh = CONFIG.learning_refusal_threshold
                    self.learning_engine.log_prediccion(
                        symbol=symbol, timestamp_15m=i15.get('timestamp', 0),
                        prob=_prob,
                        decision_sugerida='RECHAZAR' if _prob < _umbral_sh else 'FIRE',
                        decision_tomada='IGNORADA',
                        modo=getattr(CONFIG, 'learning_apply_mode', 'SHADOW'),
                        direction=direction, score_macro=score_ajustado, regime=_feats['regime'])
            except Exception as e_learn:
                print(f"  ⚠️ [LEARN] shadow {symbol}: {e_learn}")
        # ── fin LEARNING ENGINE Fase 4 ────────────────────────────────────

        # FASE 3.2: Alerta pre-disparo (usa score_ajustado)
        if (direction != 'NEUTRAL' and umbral_entrada > 0 and
            score_ajustado >= umbral_entrada * 0.90 and score_ajustado < umbral_entrada):
            notifier = getattr(self, 'notifier', None)
            if notifier:
                await notifier.enviar_telegram(
                    f"🟡 PRE-DISPARO — {symbol} | Score: {score_ajustado}/{umbral_entrada} "
                    f"({score_ajustado/umbral_entrada*100:.0f}%) | Dir: {direction} | "
                    f"Conf: {direccion_confianza} | ADX: {adx:.1f} | RSI: {rsi:.1f}"
                )

        # FASE 1.5: Seguimiento virtual NEUTRAL con convicción alta
        if direction == 'NEUTRAL' and score_macro >= 55 and adx >= 20 and adx <= 35 and self.audit_logger:
            _regime_nm2 = self._determinar_regimen_4h(symbol)
            _ema200_nm2 = i15.get('ema200_15m')
            _ema200_dist_nm2 = ((price - _ema200_nm2) / _ema200_nm2) * 100.0 if _ema200_nm2 and price else 0.0
            await self.audit_logger.iniciar_seguimiento_near_miss(
                symbol=symbol, score=score_macro,
                umbral=umbral_entrada if umbral_entrada > 0 else 70,
                direccion='NEUTRAL', precio=price,
                regime_4h=_regime_nm2,
                adx_15m=adx,
                rsi_15m=rsi,
                ema200_dist_pct=_ema200_dist_nm2,
                tipo_rechazo='NEUTRAL_CONVICCION',
                contexto={'tipo': 'NEUTRAL_CONVICCION', 'adx': adx, 'rsi': rsi, 'score_macro': score_macro}
            )

        state.score_macro_actual = score_macro

        # BLOQUE 2: TRANSICIÓN A NEUTRAL_GRID
        entro_neutral_grid = await self._evaluar_transicion_neutral_grid(
            symbol, state, direction, score_ajustado, umbral_entrada, i15, price, coin_cfg,
            direccion_confianza
        )
        if entro_neutral_grid:
            return

        # BLOQUE 3: APROBACIÓN DEL FILTRO
        if state.estado == 'ARMED':
            umbral_dinamico = self._calcular_umbral_dinamico(symbol)
            score_minimo = umbral_dinamico if umbral_dinamico > 0 else umbral_mantenimiento
        else:
            atr_percentil = self._get_atr_percentil(symbol)
            umbral_base_dinamico = self.calcular_umbral_base(symbol, atr_percentil, coin_cfg)
            score_minimo = umbral_base_dinamico

        # FASE 4.3: Score penalizado por tipo de rechazo (usa score_ajustado)
        score_penalizado = score_ajustado
        for r in rechazos:
            if 'ADX' in r: score_penalizado -= 15
            elif 'RSI' in r: score_penalizado -= 10
            elif 'Volumen' in r: score_penalizado -= 8
            elif 'MFM' in r: score_penalizado -= 5
            else: score_penalizado -= 5

        # CR1: Usar score_ajustado en lugar de score_macro para aprobación
        filtro_aprobado = False
        if len(rechazos) == 0 and direction != 'NEUTRAL' and score_ajustado >= score_minimo:
            filtro_aprobado = True
            state.filtro_macro_aprobado = True
            state.direccion_filtro = direction
            state.direccion_ultima_valida = direction
            state.metricas_dia['veces_paso_umbral'] += 1
        elif (score_penalizado >= score_minimo and len(rechazos) <= 2 and
              direction != 'NEUTRAL' and not umbral_bloqueado):
            filtro_aprobado = True
            state.filtro_macro_aprobado = True
            state.direccion_filtro = direction
            state.direccion_ultima_valida = direction
            state.metricas_dia['veces_paso_umbral'] += 1
            print(f"  [FILTRO] {symbol} DISPARO CON ADVERTENCIA | {score_macro}->{score_ajustado} (conf: {direccion_confianza})")
        else:
            state.filtro_macro_aprobado = False
            state.direccion_filtro = None

        # BLOQUE 4: LOGS, AUDITORÍA Y NEAR-MISSES
        await self._loguear_y_auditar_macro_cr1(
            symbol, state, score_macro, score_ajustado, score_minimo, rechazos, direction,
            direccion_confianza, filtro_aprobado, umbral_entrada, umbral_bloqueado, adx, i15,
            entro_neutral_grid, trend_strength, coin_cfg, i4h_disponible
        )
        
    # ═══════════════════════════════════════════════════════════════════════════════
    # METODOS AUXILIARES
    # ═══════════════════════════════════════════════════════════════════════════════
    def _calcular_umbral_filtro(self, symbol: str) -> int:
        """Calcula el umbral base del filtro macro."""
        i15 = self.indicadores_15m.get(symbol, {})
        adx = i15.get('adx', 30)

        if adx is None or np.isnan(adx) or adx > 45:
            return self.UMBRAL_BLOQUEADO_ADX_EXTREMO
        elif adx < self.ADX_RECHAZO_MIN:
            return self.UMBRAL_BLOQUEADO_ADX_BAJO
        elif self.ADX_RECHAZO_MIN <= adx < 25:
            return 75
        elif 25 <= adx <= 35:
            return 70
        else:
            return 65

    def _umbral_a_string(self, umbral: int) -> str:
        """Convierte umbral numerico a string descriptivo."""
        if umbral == self.UMBRAL_BLOQUEADO_ADX_EXTREMO:
            return "BLOQUEADO_ADX_EXTREMO"
        elif umbral == self.UMBRAL_BLOQUEADO_ADX_BAJO:
            return "BLOQUEADO_ADX_BAJO"
        elif umbral < 0:
            return f"BLOQUEADO({umbral})"
        else:
            return str(umbral)

    async def _evaluar_despausa_automatica(self, symbol: str, state: SignalState, score_macro: int):
        if state.moneda_pausada_manual:
            return
        if not state.moneda_pausada:
            return
        if score_macro >= 50:
            tiempo_pausada = int(datetime.now(pytz.UTC).timestamp()) - state.moneda_pausada_timestamp
            state.moneda_pausada = False
            state.moneda_pausada_razon = None
            state.moneda_pausada_timestamp = 0
            state.score_bajo_desde = None
            print(f"  [RESUME] {symbol} AUTO-REANUDADA | Score recuperado a {score_macro} | Pausada durante {tiempo_pausada/60:.0f}min")
        else:
            if state.moneda_pausada_timestamp > 0:
                tiempo_pausada = int(datetime.now(pytz.UTC).timestamp()) - state.moneda_pausada_timestamp
                if tiempo_pausada % 300 == 0:
                    print(f"  [PAUSA] {symbol} sigue AUTO-PAUSADA | Score: {score_macro} | Tiempo pausada: {tiempo_pausada/60:.0f}min")

    # ═══════════════════════════════════════════════════════════════════════════════
    # MAQUINA DE ESTADOS (SIN COMMITMENT SCORE — transicion directa)
    # ═══════════════════════════════════════════════════════════════════════════════
    def _alimentar_historial_1m(self, symbol: str, data: dict):
        if not data:
            return

        registro = {
            'timestamp': data.get('timestamp', 0),
            'rsi_7': data.get('rsi_7'),
            'ema_300': data.get('ema_300'),
            'close': data.get('close'),
            'high': data.get('high'),
            'low': data.get('low'),
            'wick_upper_pct': data.get('wick_upper_pct', 0),
            'wick_lower_pct': data.get('wick_lower_pct', 0),
            'body_direction': data.get('body_direction', 0),
            'volume': data.get('volume', 0),
            'volume_sma20': data.get('volume_sma20', 1),
        }

        self._historial_1m[symbol].append(registro)
        # I8 (F4.1): el gatillo breakout necesita Donchian12 + 2 cierres (14)
        if len(self._historial_1m[symbol]) > 20:
            self._historial_1m[symbol] = self._historial_1m[symbol][-20:]

    async def _actualizar_estado_maquina(self, symbol: str):
        state = self.states[symbol]
        i15 = self.indicadores_15m.get(symbol, {})
        timestamp_15m_actual = i15.get('timestamp', 0)

        # ── F0.6.B: CONFIRMACION DE GRID (Executor -> Signals) ─────────────
        # Mientras esperamos no se procesa la maquina normal. Timeout 30s.
        if state.esperando_grid_ok:
            elapsed = time.time() - state.grid_creado_ts
            if elapsed > 30:
                state.grid_creado_ok = False
                state.grid_creado_motivo = 'timeout_sin_confirmacion'
                state.esperando_grid_ok = False
                print(f"  [F0.6] {symbol} timeout esperando grid ({elapsed:.0f}s)")
            else:
                return

        if state.grid_creado_ok is not None:
            _motivo_fallo = state.grid_creado_motivo or 'sin_detalle'
            _ts_fire = state.ultimo_disparo_timestamp_15m
            if state.estado == 'FIRE':
                if state.grid_creado_ok:
                    # ── OK: emitir lo diferido (I24-A) y transicionar ──
                    payload = state.fire_payload or {}
                    _pdir = payload.get('direction') or state.ultima_direccion
                    _pprice = payload.get('price') or state.ultimo_disparo_precio
                    _pscore = payload.get('score') or state.ultimo_score
                    _pparams = payload.get('params') or state.ultimos_params or {}
                    if self.audit_logger and payload:
                        try:
                            await self.audit_logger.log_fire(
                                symbol=symbol, direccion=_pdir, precio=_pprice,
                                contexto_1m=payload.get('contexto_1m', {}),
                                contexto_15m=payload.get('contexto_15m', {}),
                                contexto_4h=payload.get('contexto_4h', {}),
                                grid_params=_pparams, score_disparo=_pscore)
                        except Exception as e_aud:
                            print(f"  [F0.6] log_fire {symbol}: {e_aud}")
                    try:
                        await self.emitir_alerta(symbol, 'FIRE', _pdir, _pscore, [], _pparams, _pprice)
                    except Exception as e_alert:
                        print(f"  [F0.6] alerta FIRE {symbol}: {e_alert}")
                    # F0.3: predictions_log SOLO FIREs reales (modo ACTIVE)
                    if (self.learning_engine is not None and
                            getattr(CONFIG, 'learning_apply_mode', 'OFF') == 'ACTIVE' and
                            payload.get('prob') is not None):
                        try:
                            self.learning_engine.log_prediccion(
                                symbol=symbol, timestamp_15m=_ts_fire,
                                prob=payload.get('prob'), decision_sugerida='FIRE',
                                decision_tomada='FIRE', modo='ACTIVE',
                                direction=_pdir, score_macro=state.score_macro_actual,
                                regime=payload.get('regime'))
                        except Exception as e_pred:
                            print(f"  [F0.6] log_prediccion {symbol}: {e_pred}")
                    state.estado = 'COOLDOWN'
                    state.cooldown_hasta = int(datetime.now(pytz.UTC).timestamp() * 1000) + 900_000
                    state.grid_fallos_consecutivos = 0
                    print(f"  [ESTADO] {symbol} -> COOLDOWN (grid confirmado OK, cooldown 15m)")
                else:
                    # ── FALLO: revertir, auditar, desmarcar, pausar tras 3 ──
                    state.estado = 'MONITOREO'
                    state.filtro_macro_aprobado = False
                    state.direccion_filtro = None
                    state.armed_timestamp = 0
                    state.ultimo_disparo_timestamp_15m = 0   # permitir retry legitimo
                    state.ultimo_disparo_evaluado = True     # I25: CB no cuenta fantasma
                    state.grid_fallos_consecutivos += 1
                    # B7: limpiar debounce en AMBOS dicts
                    self._grid_pending_creation.pop(symbol, None)
                    if hasattr(self, 'executor') and self.executor:
                        try:
                            self.executor._grid_pending_creation.pop(symbol, None)
                        except Exception:
                            pass
                    print(f"  [F0.6] {symbol} FIRE -> MONITOREO "
                          f"(grid rechazado: {_motivo_fallo})")
                    if self.audit_logger:
                        try:
                            await self.audit_logger.log_rechazado(
                                symbol=symbol,
                                direccion=state.ultima_direccion or 'NEUTRAL',
                                precio=state.ultimo_disparo_precio or 0,
                                contexto_1m=self.indicadores_1m.get(symbol, {}),
                                rechazos=[f"executor: {_motivo_fallo}"],
                                score_macro=state.score_macro_actual)
                        except Exception as e_aud:
                            print(f"  [F0.6] log_rechazado {symbol}: {e_aud}")
                    # B8-A: desmarcar snapshot FIRE (el grid no existio)
                    try:
                        import learning_db as _ldb
                        def _desmarcar(sym=symbol, ts=_ts_fire):
                            conn = _ldb._get_conn()
                            conn.execute(
                                "UPDATE feature_snapshots SET evento_asociado = NULL, "
                                "evento_id = NULL WHERE symbol = ? AND timestamp_15m = ? "
                                "AND evento_asociado IN ('FIRE', 'FIRE_BREAKOUT')",
                                (sym, ts))
                            conn.commit()
                        await _ldb._run(_desmarcar)
                        # I67: quitar la marca pendiente del collector (si el
                        # flush aun no la habia persistido, el UPDATE no matcheo
                        # y el flush posterior la re-marcaria).
                        if self.learning_engine is not None:
                            collector = self.learning_engine.collector
                            with collector._lock:
                                collector._pending_markings = [
                                    (s, t, e, ts) for (s, t, e, ts) in collector._pending_markings
                                    if not (s == symbol and ts == _ts_fire)
                                ]
                    except Exception as e_unmark:
                        print(f"  [F0.6] desmarcar FIRE {symbol}: {e_unmark}")
                    # Pausa 30 min tras 3 fallos (B6: escape via notifier)
                    if state.grid_fallos_consecutivos >= 3:
                        state.grid_pausa_hasta = time.time() + 1800
                        print(f"  [F0.6-PAUSA] {symbol} 3 fallos consecutivos -> 30 min")
                        notifier = getattr(self, 'notifier', None)
                        if notifier:
                            try:
                                _motivo_safe = (notifier._escape_html(str(_motivo_fallo))
                                                if hasattr(notifier, '_escape_html')
                                                else str(_motivo_fallo))
                                await notifier.enviar_telegram(
                                    f"⛔ <b>{symbol} BLOQUEADO 30 min</b>\n"
                                    f"3 FIREs rechazados por el executor:\n"
                                    f"<code>{_motivo_safe}</code>")
                            except Exception:
                                pass
            # I22: limpiar flags en TODOS los caminos
            state.grid_creado_ok = None
            state.grid_creado_motivo = None
            state.esperando_grid_ok = False
            state.fire_payload = None
            return

        if state.moneda_pausada or state.moneda_pausada_manual:
            if state.estado != 'MONITOREO':
                estado_anterior_log = state.estado
                state.estado = 'MONITOREO'
                state.velas_confirmacion = 0
                state.filtro_macro_aprobado = False
                state.direccion_filtro = None
                state.armed_timestamp = 0
                state.neutral_grid_timestamp = 0  # FASE 5: Reset
                tipo_pausa = "MANUAL" if state.moneda_pausada_manual else "AUTO"
                if self.audit_logger and estado_anterior_log != 'MONITOREO':
                    await self.audit_logger.log_cambio_estado(
                        symbol=symbol, de=estado_anterior_log, a='MONITOREO',
                        direccion=state.direccion_ultima_valida,
                        score_macro=state.score_macro_actual
                    )
                    state._prev_estado = 'MONITOREO'
                print(f"  [PAUSA] {symbol} -> MONITOREO (pausa {tipo_pausa} activa)")
            return

        # FASE 2.2: CIRCUIT BREAKER por regimen (F3.2)
        if state.ultimo_disparo_precio > 0 and not state.ultimo_disparo_evaluado:
            price_actual = self.indicadores_1m.get(symbol, {}).get('close', 0)
            # F3.2 (I61): regimen 5-estado para el CB
            # F13a.4: TRAP se trata como RANGE en logica 5-estado
            _regimen_cb = self._regimen_para_senales(symbol, 'RANGE')
            _atr15 = i15.get('atr') or 0          # I65: guard > 0 antes de multiplicar

            _inval = None
            if _regimen_cb in ('TREND_UP', 'TREND_DOWN'):
                # F4.2 creara este atributo; hasta entonces None -> fallback
                # a la regla RANGE (I56: orden de fases, no es bug).
                _inval = getattr(state, 'breakout_invalidation_level', None)

            if _regimen_cb == 'PANIC':
                # PANIC: solo incrementa si el movimiento ADVERSO > 1xATR15m
                # (I62 ruta A: direccional). Menor -> NO resetea (I57).
                if state.ultimo_disparo_direccion == 'SHORT':
                    _mov_contra = price_actual - state.ultimo_disparo_precio
                else:
                    _mov_contra = state.ultimo_disparo_precio - price_actual
                if _mov_contra < 0:
                    _mov_contra = 0.0
                if _atr15 > 0 and _mov_contra > _atr15 * 1.0:
                    state.disparos_consecutivos += 1
                    state.ultimo_disparo_fue_rentable = False
                    print(f"  [CB-PANIC] {symbol} movimiento adverso "
                          f"{_mov_contra:.4f} > ATR {_atr15:.4f} -> contador +1")
                else:
                    print(f"  [CB-PANIC] {symbol} movimiento menor "
                          f"({_mov_contra:.4f} <= ATR {_atr15:.4f}) -> contador NO sube")
            elif _inval is not None:
                # TREND/BREAKOUT: invalidacion de nivel (F4.2+). I63: ambas
                # direcciones.
                if _regimen_cb == 'TREND_DOWN' and price_actual > _inval:
                    state.disparos_consecutivos += 1
                    state.ultimo_disparo_fue_rentable = False
                    print(f"  [CB-BREAKOUT] {symbol} precio {price_actual:.4f} > "
                          f"invalidacion {_inval:.4f} -> contador +1")
                elif _regimen_cb == 'TREND_UP' and price_actual < _inval:
                    state.disparos_consecutivos += 1
                    state.ultimo_disparo_fue_rentable = False
                    print(f"  [CB-BREAKOUT] {symbol} precio {price_actual:.4f} < "
                          f"invalidacion {_inval:.4f} -> contador +1")
            else:
                # RANGE/VOLATILE (y TREND pre-F4.2 por I56): ±0.3% original,
                # conservando el RESET a 0 cuando el disparo fue rentable.
                if price_actual > 0:
                    if state.ultimo_disparo_direccion == 'SHORT':
                        fue_rentable = price_actual <= state.ultimo_disparo_precio * 1.003
                    else:
                        fue_rentable = price_actual >= state.ultimo_disparo_precio * 0.997
                    razon_pnl = f"Precio spot: ${price_actual:.4f}"
                else:
                    fue_rentable = True
                    razon_pnl = "Sin precio disponible"
                if not fue_rentable:
                    state.disparos_consecutivos += 1
                    state.ultimo_disparo_fue_rentable = False
                    print(f"  [CB] {symbol} Disparo en perdida | "
                          f"#{state.disparos_consecutivos} | {razon_pnl}")
                else:
                    state.disparos_consecutivos = 0
                    state.ultimo_disparo_fue_rentable = True
                    print(f"  [CB] {symbol} Disparo rentable | Reset contador | {razon_pnl}")

            state.ultimo_disparo_evaluado = True

            if state.disparos_consecutivos >= CONFIG.circuit_breaker_disparos:
                await self._activar_circuit_breaker(symbol)
                return
                
        # FASE 5: Si esta en NEUTRAL_GRID, evaluar aborto de emergencia por precio 1m
        # El aborto macro (ADX/RSI/EMA) se evalua en el loop principal (run) con evaluar_aborto_neutral_grid
        # F2.4: Aborto de emergencia por ruptura de límites del grid + 0.5% margen
        if state.estado == 'NEUTRAL_GRID':
            grid_params = getattr(state, 'grid_params_neutral', None)

            # --- NUEVO: Validación defensiva ---
            if not isinstance(grid_params, dict):
                print(f"  ⚠️ [NEUTRAL_GRID] {symbol} grid_params_neutral no es dict ({type(grid_params)}), skip aborto emergencia")
                return  # No hay grid que monitorear
            # -----------------------------------

            price_1m = self.indicadores_1m.get(symbol, {}).get('close', 0)
            lower = grid_params.get('lower_limit', 0)
            upper = grid_params.get('upper_limit', 0)

            # Validación defensiva adicional: lower debe ser < upper
            if lower > 0 and upper > 0 and upper > lower:
                margen = 0.005
                if price_1m > 0 and (price_1m < lower * (1 - margen) or price_1m > upper * (1 + margen)):
                    # FASE 2: NO abortar/cerrar inmediatamente. Solo transicionar señal
                    # a MONITOREO (sin nuevas entradas). El executor maneja los 3 niveles
                    # de salida via _evaluar_rango_grid (pausa → timeout → hard stop).
                    state.estado = 'MONITOREO'
                    state.neutral_grid_timestamp = 0
                    # NO limpiar grid_params_neutral — el executor lo necesita para
                    # la evaluación de rango en _evaluar_rango_grid.
                    # NOTA DE CONSISTENCIA: la ruta de aborto macro (run() 15m, timeout/ATR)
                    # SÍ lo limpia porque signals abandona el grid por completo. Aquí solo
                    # se pausa la generación de señales (N1) y el executor sigue gestionando
                    # el cierre por timeout (N2) o hard stop (N3) con los params intactos.
                    if symbol in self._grid_pending_creation:
                        del self._grid_pending_creation[symbol]
                    print(f"  ⚠️ [NEUTRAL_GRID] {symbol} -> MONITOREO (precio {price_1m:.4f} fuera de grid "
                          f"[{lower:.4f}, {upper:.4f}] + margen 0.5%) — NIVEL 1: coverage pausado, "
                          f"executor gestiona cierre por timeout/hard-stop")
                    if self.audit_logger:
                        await self.audit_logger.log_cambio_estado(
                            symbol=symbol, de='NEUTRAL_GRID', a='MONITOREO',
                            direccion='NEUTRAL', score_macro=state.score_macro_actual,
                            contexto_macro={'razon': 'Precio fuera de grid + 0.5% (NIVEL 1, sin cierre inmediato)'}
                        )
                        state._prev_estado = 'MONITOREO'
                        await self.audit_logger.log_evento_grid_simulacion(
                            symbol=symbol, tipo='NEUTRAL_GRID_RANGO', grid_id=0,
                            evento_simulacion={'razon': 'precio_fuera_rango_nivel_1', 'precio': price_1m, 'lower': lower, 'upper': upper},
                            pnl_acumulado=0.0
                        )
                    # FASE 2: NO enviar aborto al executor — dejar que _evaluar_rango_grid
                    # gestione el cierre con timeout (grid_rango_timeout_min) o hard stop.
                    return
            elif lower > 0 and upper > 0 and upper <= lower:
                print(f"  ⚠️ [NEUTRAL_GRID] {symbol} Grid params inválidos: upper({upper}) <= lower({lower}), abortando")
                state.estado = 'MONITOREO'
                state.neutral_grid_timestamp = 0
                state.grid_params_neutral = None
                return
            # Si no hay aborto de emergencia, mantener NEUTRAL_GRID sin seguir máquina tradicional
            return

        estado_anterior_log = state.estado

        if state.estado == 'COOLDOWN':
            # F0.6.A (I27/I28): 15 min reales desde la confirmacion del grid.
            # I40: si cooldown_hasta==0 (COOLDOWN forzado por circuit breaker)
            # se conserva la condicion original por timestamp (no romper CB).
            ahora_ms = int(datetime.now(pytz.UTC).timestamp() * 1000)
            if state.cooldown_hasta > 0:
                _cooldown_ok = ahora_ms >= state.cooldown_hasta
            else:
                _cooldown_ok = timestamp_15m_actual != state.ultimo_disparo_timestamp_15m
            if _cooldown_ok:
                if state.filtro_macro_aprobado:
                    state.estado = 'ARMED'
                    state.velas_confirmacion = 0
                    state.armed_timestamp = int(datetime.now(pytz.UTC).timestamp() * 1000)
                    print(f"  [ESTADO] {symbol} -> ARMED (cooldown cumplido, filtro activo)")
                else:
                    state.estado = 'MONITOREO'
                    state.velas_confirmacion = 0
                    state.direccion_filtro = None
                    state.armed_timestamp = 0
                    print(f"  [ESTADO] {symbol} -> MONITOREO (cooldown cumplido, filtro perdido)")
            return

        if state.estado == 'MONITOREO':
            print(f"  [MAQUINA] {symbol} MONITOREO | filtro_aprobado={state.filtro_macro_aprobado} | direccion={state.direccion_filtro} | pausa={state.moneda_pausada} | pausa_manual={state.moneda_pausada_manual}")
            if state.filtro_macro_aprobado and state.direccion_filtro:
                # FASE 6: Transicion DIRECTA a ARMED (sin commitment score)
                state.estado = 'ARMED'
                state.velas_confirmacion = 0
                state.armed_timestamp = int(datetime.now(pytz.UTC).timestamp() * 1000)
                print(f"  [ESTADO] {symbol} -> ARMED ({state.direccion_filtro})")
            else:
                if CONFIG.hysteresis_suavizada and state.velas_confirmacion > 0:
                    state.velas_confirmacion = max(0, state.velas_confirmacion - CONFIG.hysteresis_decremento)
                else:
                    state.velas_confirmacion = 0

        elif state.estado == 'ARMED':
            ahora_ms = int(datetime.now(pytz.UTC).timestamp() * 1000)
            if state.armed_timestamp > 0:
                tiempo_en_armed_ms = ahora_ms - state.armed_timestamp
                armed_timeout_ms = self.ARMED_TIMEOUT_MIN * 60 * 1000
                if tiempo_en_armed_ms > armed_timeout_ms:
                    state.estado = 'MONITOREO'
                    state.velas_confirmacion = 0
                    state.filtro_macro_aprobado = False
                    state.direccion_filtro = None
                    state.armed_timestamp = 0
                    print(f"  [ESTADO] {symbol} -> MONITOREO (timeout ARMED: {tiempo_en_armed_ms/60000:.0f}min)")
                    if self.audit_logger:
                        await self.audit_logger.log_cambio_estado(
                            symbol=symbol, de='ARMED', a='MONITOREO',
                            direccion=state.direccion_ultima_valida
                        )
                        state._prev_estado = 'MONITOREO'
                    return

            if not state.filtro_macro_aprobado or not state.direccion_filtro:
                if CONFIG.hysteresis_suavizada:
                    state.velas_confirmacion += 1
                    if state.velas_confirmacion >= CONFIG.hysteresis_velas:
                        state.estado = 'MONITOREO'
                        state.velas_confirmacion = 0
                        state.filtro_macro_aprobado = False
                        state.direccion_filtro = None
                        state.armed_timestamp = 0
                        print(f"  [ESTADO] {symbol} -> MONITOREO (filtro roto, {CONFIG.hysteresis_velas} velas contrarias)")
                else:
                    state.velas_confirmacion += 1
                    if state.velas_confirmacion >= CONFIG.hysteresis_velas:
                        state.estado = 'MONITOREO'
                        state.velas_confirmacion = 0
                        state.filtro_macro_aprobado = False
                        state.direccion_filtro = None
                        state.armed_timestamp = 0
                        print(f"  [ESTADO] {symbol} -> MONITOREO (filtro roto, {CONFIG.hysteresis_velas} velas 1m)")

        if estado_anterior_log != state.estado:
            if self.audit_logger:
                await self.audit_logger.log_cambio_estado(
                    symbol=symbol,
                    de=estado_anterior_log,
                    a=state.estado,
                    direccion=state.direccion_filtro or state.direccion_ultima_valida
                )
            state._prev_estado = state.estado

    # ═══════════════════════════════════════════════════════════════════════════════
    # UMBRAL DINAMICO PARA MANTENER ARMED
    # ═══════════════════════════════════════════════════════════════════════════════
    def _calcular_umbral_dinamico(self, symbol: str) -> int:
        """Calcula umbral dinamico para mantener ARMED segun ATR historico."""
        atr_historico = self._atr15m_historico.get(symbol, [])
        if len(atr_historico) < 20:
            return self.SCORE_DISPARO_MIN

        atr_actual = atr_historico[-1]
        atr_p20 = np.percentile(atr_historico, 20)
        atr_p80 = np.percentile(atr_historico, 80)

        if atr_p80 > atr_p20:
            atr_normalizado = (atr_actual - atr_p20) / (atr_p80 - atr_p20)
        else:
            atr_normalizado = 0.5

        atr_normalizado = max(0.0, min(1.0, atr_normalizado))

        score_min = CONFIG.score_min_consolidacion - atr_normalizado * (CONFIG.score_min_consolidacion - CONFIG.score_min_expansion)
        score_min = int(round(score_min))

        rango = self._rango_reciente.get(symbol, {})
        highs = rango.get('highs', [])
        lows = rango.get('lows', [])
        i15 = self.indicadores_15m.get(symbol, {})
        price = i15.get('close', 0)

        if len(highs) >= 10 and len(lows) >= 10 and price > 0:
            recent_high = max(highs)
            recent_low = min(lows)
            rango_size = recent_high - recent_low

            if price > recent_high + rango_size * 0.01 or price < recent_low - rango_size * 0.01:
                score_min_pre_exp = max(CONFIG.score_min_expansion, score_min - 10)
                print(f"  [EXPANSION] {symbol} PRE-EXPANSION detectada | Umbral: {score_min} -> {score_min_pre_exp}")
                return score_min_pre_exp

        return score_min

    # ═══════════════════════════════════════════════════════════════════════════════
    # GATILLO Y DISPARO
    # ═══════════════════════════════════════════════════════════════════════════════
    async def evaluar_gatillo(self, symbol: str):
        """F4.3: dispatch por regimen -> breakout (TREND/PANIC) o mean-rev."""
        state = self.states[symbol]
        if not self.indicadores_1m.get(symbol):
            return
        if state.estado != 'ARMED':
            return
        if state.grid_pausa_hasta > time.time():
            return
        # F13a.4: TRAP se trata como RANGE en logica 5-estado
        _reg = self._regimen_para_senales(symbol, 'RANGE')
        if _reg in ('TREND_UP', 'TREND_DOWN', 'PANIC'):
            await self.evaluar_gatillo_breakout(symbol)
        else:
            await self.evaluar_gatillo_mean_rev(symbol)

    async def evaluar_gatillo_breakout(self, symbol: str):
        """F4.1: gatillo breakout (BOS Donchian12 1m + volumen + MFM).

        Ruta paralela a mean-rev; solo activa en TREND_UP/TREND_DOWN/PANIC.
        """
        i1m = self.indicadores_1m.get(symbol)
        i15 = self.indicadores_15m.get(symbol)
        state = self.states[symbol]
        if not i1m or not i15 or state.estado != 'ARMED':
            return
        if state.grid_pausa_hasta > time.time():
            return
        if state.moneda_pausada or state.moneda_pausada_manual:
            return

        # F13a.4: TRAP se trata como RANGE en logica 5-estado
        _reg = self._regimen_para_senales(symbol, 'RANGE')
        if _reg not in ('TREND_UP', 'TREND_DOWN', 'PANIC'):
            return

        direction = 'SHORT' if _reg in ('TREND_DOWN', 'PANIC') else 'LONG'

        # -- BOS (I75 ruta A): Donchian12 de las 12 velas PREVIAS a los 2
        #    cierres de confirmacion. Requiere >= 14 velas (I8: cap 20). --
        hist = self._historial_1m.get(symbol) or []
        if len(hist) < 14:
            return
        nivel_ventana = hist[-14:-2]
        highs = [h.get('high') for h in nivel_ventana if h.get('high') is not None]
        lows = [h.get('low') for h in nivel_ventana if h.get('low') is not None]
        closes_conf = [h.get('close') for h in hist[-2:] if h.get('close') is not None]
        if len(highs) < 12 or len(lows) < 12 or len(closes_conf) < 2:
            return
        don_high_12 = max(highs)
        don_low_12 = min(lows)
        precio_actual = float(i1m.get('close') or 0)
        if precio_actual <= 0:
            return

        if direction == 'SHORT':
            rompio = precio_actual < don_low_12
            confirmado = all(c < don_low_12 for c in closes_conf)
        else:
            rompio = precio_actual > don_high_12
            confirmado = all(c > don_high_12 for c in closes_conf)
        if not (rompio and confirmado):
            return

        # -- Volumen: 1m Y 15m deben confirmar --
        vol_ratio_1m = (i1m.get('volume') or 0) / max(i1m.get('volume_sma20') or 1, 1)
        vol_ratio_15m = (i15.get('volume') or 0) / max(i15.get('volume_sma20') or 1, 1)
        if vol_ratio_1m < 2.0 or vol_ratio_15m < 1.5:
            return

        # -- MFM alineado (relax en PANIC) --
        mfm = i15.get('mfm_sma5') or 0
        umbral_mfm = -0.40 if _reg == 'PANIC' else -0.25
        if direction == 'SHORT' and mfm > umbral_mfm:
            return
        if direction == 'LONG' and mfm < -umbral_mfm:
            return

        # -- Anti-duplicacion (I74): 1 grid por simbolo --
        if hasattr(self, 'executor') and self.executor:
            if symbol in self.executor._grids:
                print(f"  [BREAKOUT] {symbol} ya tiene grid activo, no re-dispara")
                return

        # -- F8.4: entry_rules BREAKOUT (F7: symbol/direction/regime=None) ---
        _entry_mode = getattr(CONFIG, 'learning_entry_rules_mode', 'OFF')
        if (self.learning_engine is not None and
                _entry_mode in ('SHADOW', 'ACTIVE')):
            try:
                _block, _motivo, _ = (
                    self.learning_engine.entry_engine.evaluar(
                        tipo='BREAKOUT', symbol=symbol, direction=direction,
                        regime=_reg,
                        context=self._contexto_entry_rules(symbol, i15),
                        score_actual=80))  # F9.5-P3: fijo 80 (placeholder)
                if _block and _entry_mode == 'ACTIVE':
                    print(f"  [ENTRY-RULE] {symbol} BREAKOUT bloqueado | "
                          f"{_motivo}")
                    return
                if _block:
                    print(f"  [ENTRY-RULE-SHADOW] {symbol} BREAKOUT "
                          f"bloquearia | {_motivo}")
            except Exception as e_entry:
                print(f"  [ENTRY-RULE] BREAKOUT {symbol}: {e_entry}")
        # -- fin F8.4 -------------------------------------------------------

        state.score_macro_actual = 80
        state.direccion_filtro = direction
        await self._procesar_disparo_breakout(
            symbol, direction, precio_actual, i1m, i15, _reg)

    async def evaluar_gatillo_mean_rev(self, symbol: str):
        i1m = self.indicadores_1m.get(symbol)
        state = self.states[symbol]

        if not i1m:
            return
        if state.estado != 'ARMED':
            return
        # F0.6.6: pausa tras 3 FIREs rechazados por el executor
        if state.grid_pausa_hasta > time.time():
            return
        if not state.filtro_macro_aprobado or not state.direccion_filtro:
            return

        score_min_dinamico = self._calcular_umbral_dinamico(symbol)
        if state.score_macro_actual < score_min_dinamico:
            return
        if state.moneda_pausada or state.moneda_pausada_manual:
            return

        required_1m = ['rsi_7', 'ema_300', 'close', 'high', 'low', 'open']
        if any(i1m.get(k) is None for k in required_1m):
            return

        direction = state.direccion_filtro
        price = i1m['close']
        rsi_7 = i1m['rsi_7']
        ema_300 = i1m['ema_300']
        high = i1m['high']
        low = i1m['low']
        wick_upper = i1m.get('wick_upper_pct', 0)
        wick_lower = i1m.get('wick_lower_pct', 0)
        body_dir = i1m.get('body_direction', 0)

        i15 = self.indicadores_15m.get(symbol, {})
        timestamp_15m_actual = i15.get('timestamp', 0)
        if timestamp_15m_actual == state.ultimo_disparo_timestamp_15m:
            return

        mecha_valida_short = i1m.get('mecha_valida_short')
        mecha_valida_long = i1m.get('mecha_valida_long')

        if mecha_valida_short is None:
            mecha_valida_short = (
                high >= ema_300 * 0.9995 and
                price < high * 0.999 and
                body_dir <= 0 and
                wick_upper >= CONFIG.wick_min_pct
            )
        if mecha_valida_long is None:
            mecha_valida_long = (
                low <= ema_300 * 1.0005 and
                price > low * 1.001 and
                body_dir >= 0 and
                wick_lower >= CONFIG.wick_min_pct
            )

        if direction == 'SHORT':
            rsi_trigger = rsi_7 >= CONFIG.rsi_micro_short_trigger
            if rsi_trigger and mecha_valida_short:
                await self._procesar_disparo(symbol, direction, price, i1m, i15)

        elif direction == 'LONG':
            rsi_trigger = rsi_7 <= CONFIG.rsi_micro_long_trigger
            if rsi_trigger and mecha_valida_long:
                await self._procesar_disparo(symbol, direction, price, i1m, i15)

    async def _procesar_disparo_breakout(self, symbol, direction, price,
                                         i1m, i15, regimen):
        """F4.2: disparo de la ruta breakout (paralela a mean-rev).

        F0.6: encola y espera confirmacion (sin COOLDOWN ciego).
        I24-A: log_fire/alerta se emiten en la confirmacion OK (payload).
        F3.2/I56/I66: setea breakout_invalidation_level y campos de CB.
        """
        state = self.states[symbol]
        i4h = self.indicadores_4h.get(symbol, {})
        atr_15m = i15.get('atr') or (price * 0.001)

        params, rechazos = self.calcular_parametros_grid_blindado(
            price, direction, atr_15m, i15, i4h, symbol, state)
        if rechazos or not params:
            print(f"  [BREAKOUT] {symbol} rechazado: "
                  f"{rechazos[0] if rechazos else 'sin params'}")
            return

        # Invalidacion de nivel (F3.2/F4.4, I75 ruta A): MISMA ventana del
        # gatillo (Donchian12 de hist[-14:-2]) +- 0.5*ATR15m.
        hist = self._historial_1m.get(symbol) or []
        state.breakout_invalidation_level = None
        if len(hist) >= 14:
            nivel_ventana = hist[-14:-2]
            highs = [h.get('high') for h in nivel_ventana if h.get('high') is not None]
            lows = [h.get('low') for h in nivel_ventana if h.get('low') is not None]
            if len(highs) >= 12 and len(lows) >= 12:
                margen = atr_15m * 0.5
                state.breakout_invalidation_level = (
                    min(lows) + margen if direction == 'SHORT'
                    else max(highs) - margen)

        state.estado = 'FIRE'
        state.ultimo_disparo_timestamp_15m = i15.get('timestamp', 0)
        state.ultima_direccion = direction
        state.ultimo_score = 80
        state.ultimos_params = params
        state.ultimo_disparo_precio = price
        state.ultimo_disparo_direccion = direction
        state.ultimo_disparo_evaluado = False

        # F0.2: marcar snapshot (I71: B8-A desmarca FIRE_BREAKOUT tambien)
        if self.learning_engine is not None:
            try:
                self.learning_engine.collector.marcar_evento(
                    symbol=symbol, tipo='FIRE_BREAKOUT',
                    evento_id=state.ultimo_disparo_timestamp_15m,
                    timestamp_15m=i15.get('timestamp', 0))
            except Exception as e:
                print(f"  [BREAKOUT] marcar FIRE_BREAKOUT {symbol}: {e}")

        print(f"  [BREAKOUT] {symbol} FIRE {direction} | regimen {regimen} | "
              f"invalidacion {state.breakout_invalidation_level}")

        # I24-A: payload diferido (misma forma que mean-rev; prob=None)
        state.fire_payload = {
            'direction': direction,
            'price': price,
            'score': 80,
            'params': params,
            'prob': None,
            'regime': regimen,
            'contexto_1m': {
                'rsi_7': i1m.get('rsi_7'),
                'ema_300': i1m.get('ema_300'),
                'close': i1m.get('close'),
                'high': i1m.get('high'),
                'low': i1m.get('low'),
                'wick_upper_pct': i1m.get('wick_upper_pct'),
                'wick_lower_pct': i1m.get('wick_lower_pct'),
                'body_direction': i1m.get('body_direction'),
                'volume': i1m.get('volume'),
                'volume_sma20': i1m.get('volume_sma20'),
                'atr_1m': i1m.get('atr_1m'),
                'mecha_valida_short': i1m.get('mecha_valida_short'),
                'mecha_valida_long': i1m.get('mecha_valida_long'),
                'ema300_distancia_pct': i1m.get('ema300_distancia_pct'),
            },
            'contexto_15m': {
                'rsi': i15.get('rsi'),
                'adx': i15.get('adx'),
                'macd_hist': i15.get('macd_hist'),
                'atr': i15.get('atr'),
                'ema200_15m': i15.get('ema200_15m'),
                'ema50_15m': i15.get('ema50_15m'),
                'volume': i15.get('volume'),
                'volume_sma20': i15.get('volume_sma20'),
                'recent_high': i15.get('recent_high'),
                'recent_low': i15.get('recent_low'),
                'mfm_15m': i15.get('mfm_15m'),
                'mfm_sma5': i15.get('mfm_sma5'),
            },
            'contexto_4h': {
                'ema200_4h': i4h.get('ema200_4h'),
                'close': i4h.get('close'),
            },
        }

        # F0.6: enqueue + esperar confirmacion (NO COOLDOWN ciego)
        if (CONFIG.trading_mode in ('TESTNET', 'REAL') and
                hasattr(self, 'executor') and self.executor):
            try:
                self.executor._grid_pending_creation.pop(symbol, None)   # B7
            except Exception:
                pass
            state.esperando_grid_ok = True
            state.grid_creado_ok = None
            state.grid_creado_motivo = None
            state.grid_creado_ts = time.time()
            try:
                await self.executor.queue.put({
                    'tipo': 'CREAR_GRID',
                    'symbol': symbol,
                    'direction': direction,
                    'params': params,
                    'price': price
                })
                print(f"  [FASE 1] {symbol} CREAR_GRID (breakout) encolado, "
                      f"esperando confirmacion...")
            except Exception as e:
                state.esperando_grid_ok = False
                state.grid_creado_ok = False
                state.grid_creado_motivo = f'enqueue_error: {e}'
                print(f"  [BREAKOUT] {symbol} error enqueue: {e}")
            return

        # I19: sin executor -> cooldown real
        state.estado = 'COOLDOWN'
        state.cooldown_hasta = int(datetime.now(pytz.UTC).timestamp() * 1000) + 900_000
        print(f"  [ESTADO] {symbol} -> COOLDOWN (breakout sin executor, cooldown 15m)")

    async def _procesar_disparo(self, symbol: str, direction: str, price: float, i1m: dict, i15: dict):
        state = self.states[symbol]
        i4h = self.indicadores_4h.get(symbol, {})
        atr_15m = i15.get('atr', price * 0.001)

        params, rechazos = self.calcular_parametros_grid_blindado(
            price, direction, atr_15m, i15, i4h, symbol, state
        )

        if rechazos:
            print(f"  [DISPARO] {symbol} DISPARO RECHAZADO | {rechazos[0]}")

            if self.audit_logger:
                await self.audit_logger.log_rechazado(
                    symbol=symbol,
                    direccion=direction,
                    precio=price,
                    contexto_1m=i1m,
                    contexto_macro={
                        'rsi_15m': i15.get('rsi'),
                        'adx': i15.get('adx'),
                        'score_macro': self._calcular_score_macro(i15)
                    },
                    rechazos=rechazos,
                    score_macro=i15.get('score_macro')
                )

            await self.emitir_alerta(symbol, 'RECHAZADO', direction, 0, rechazos, None, price)
            return

        # -- F8.2: entry_rules FIRE (I101/P6: learning_entry_rules_mode) ---
        _entry_mode = getattr(CONFIG, 'learning_entry_rules_mode', 'OFF')
        if (self.learning_engine is not None and
                _entry_mode in ('SHADOW', 'ACTIVE')):
            try:
                _reg_entry = self._regimen_para_senales(symbol, 'RANGE')  # F13a.4
                _score_macro = self._calcular_score_macro(i15)
                _block, _motivo, _delta = (
                    self.learning_engine.entry_engine.evaluar(
                        tipo='FIRE', symbol=symbol, direction=direction,
                        regime=_reg_entry,
                        context=self._contexto_entry_rules(symbol, i15),
                        # F9.5-P3: score REAL del disparo (no el macro)
                        score_actual=self._calcular_score_disparo(
                            i1m, direction)))
                if _block and _entry_mode == 'ACTIVE':
                    _razon = f"entry_rule_FIRE: {_motivo}"
                    print(f"  [ENTRY-RULE] {symbol} FIRE bloqueado | {_razon}")
                    if self.audit_logger:
                        await self.audit_logger.log_rechazado(
                            symbol=symbol, direccion=direction, precio=price,
                            contexto_1m=i1m,
                            contexto_macro={'score_macro': _score_macro},
                            rechazos=[_razon],
                            score_macro=_score_macro)
                    await self.emitir_alerta(symbol, 'RECHAZADO', direction,
                                             0, [_razon], None, price)
                    return
                if _block:
                    print(f"  [ENTRY-RULE-SHADOW] {symbol} FIRE "
                          f"bloquearia | {_motivo}")
                elif _delta:
                    print(f"  [ENTRY-RULE] {symbol} FIRE ALLOW "
                          f"(score_delta={_delta}, no aplicado en F8)")
            except Exception as e_entry:
                print(f"  [ENTRY-RULE] FIRE {symbol}: {e_entry}")
        # -- fin F8.2 -------------------------------------------------------

        # ── LEARNING ENGINE Fase 5 — REFUSAL-FIRST (corrección C-3) ─────────
        # Se evalúa ANTES de mutar state.estado='FIRE' y antes de log_fire:
        # un rechazo aquí deja la máquina de estados intacta y registra
        # RECHAZADO (no FIRE+RECHAZADO contradictorios).
        _prob = None
        _feats = {'regime': self._regimen_para_senales(symbol, 'RANGE')}
        if (self.learning_engine is not None and
                getattr(CONFIG, 'learning_apply_mode', 'OFF') == 'ACTIVE'):
            try:
                from coin_config_adapter import get_coin_config as _gcc
                _umbral = _gcc(symbol).get('learning_refusal_threshold',
                                          CONFIG.learning_refusal_threshold)
                _perfil = await self.learning_engine.get_perfil(symbol)
                _feats = {'regime': self._regimen_para_senales(symbol, 'RANGE'),
                          'rsi_15m': i15.get('rsi'), 'adx_15m': i15.get('adx'),
                          'mfm_15m': i15.get('mfm_15m'), 'mfm_sma5': i15.get('mfm_sma5'),
                          'macd_hist': i15.get('macd_hist')}
                _prob = self.learning_engine.compute_confidence(_perfil, direction, _feats)
                if _prob < _umbral:
                    _razon = f"learning_refusal: prob={_prob:.3f} < {_umbral}"
                    print(f"  🧠 [LEARN-ACTIVE] {symbol} FIRE RECHAZADO | {_razon}")
                    await self.audit_logger.log_rechazado(
                        symbol=symbol, direccion=direction, precio=price,
                        contexto_1m=i1m, contexto_macro={'score_macro': i15.get('score_macro')},
                        rechazos=[_razon], score_macro=i15.get('score_macro'))
                    await self.emitir_alerta(symbol, 'RECHAZADO', direction, 0, [_razon], None, price)
                    self.learning_engine.log_prediccion(
                        symbol=symbol, timestamp_15m=i15.get('timestamp', 0),
                        prob=_prob, decision_sugerida='RECHAZAR',
                        decision_tomada='REJECT', modo='ACTIVE',
                        direction=direction, score_macro=i15.get('score_macro'),
                        regime=_feats['regime'])
                    return
            except Exception as e_learn:
                print(f"  ⚠️ [LEARN] refusal {symbol}: {e_learn}")
        # ── fin LEARNING ENGINE Fase 5 ─────────────────────────────────────

        score = self._calcular_score_disparo(i1m, direction)

        state.estado = 'FIRE'
        state.ultimo_disparo_timestamp_15m = i15.get('timestamp', 0)
        state.ultima_direccion = direction
        state.ultimo_score = score
        state.ultimos_params = params
        # Guardar datos para evaluación de Circuit Breaker (Bug Crítico #3)
        state.ultimo_disparo_precio = price
        state.ultimo_disparo_direccion = direction
        state.ultimo_disparo_evaluado = False

        # F0.2: marcar snapshot con evento FIRE (decision de senal).
        # I24-A: log_fire/alerta/log_prediccion se difieren a la confirmacion
        # del grid (F0.6.B); esto SOLO marca el snapshot.
        if self.learning_engine is not None:
            try:
                self.learning_engine.collector.marcar_evento(
                    symbol=symbol, tipo='FIRE',
                    evento_id=state.ultimo_disparo_timestamp_15m,
                    timestamp_15m=i15.get('timestamp', 0))
            except Exception as e:
                print(f"  [LEARN] marcar FIRE {symbol}: {e}")

        score_min_usado = self._calcular_umbral_dinamico(symbol)
        umbral_info = f" | Umbral: {score_min_usado}" if score_min_usado != self.SCORE_DISPARO_MIN else ""

        if params.get('auto_compressed'):
            print(f"  [FIRE] {symbol} -> FIRE ({direction}) | Score: {score}{umbral_info} | GRID AUTO-COMPRIMIDO")
        else:
            print(f"  [FIRE] {symbol} -> FIRE ({direction}) | Score: {score}{umbral_info} | Grid: {params['grid_count']} lineas")

        # FASE 6 FIX: Doble candado para FIRE (nunca emitir params=None)
        if params is None:
            params = {}

        # I24-A: NO emitir log_fire/alerta/log_prediccion aqui. Se difieren a
        # la confirmacion del grid (rama OK de F0.6.B). Se guarda el payload.
        state.fire_payload = {
            'direction': direction,
            'price': price,
            'score': score,
            'params': params,
            'prob': _prob,
            'regime': _feats.get('regime'),
            'contexto_1m': {
                'rsi_7': i1m.get('rsi_7'),
                'ema_300': i1m.get('ema_300'),
                'close': i1m.get('close'),
                'high': i1m.get('high'),
                'low': i1m.get('low'),
                'wick_upper_pct': i1m.get('wick_upper_pct'),
                'wick_lower_pct': i1m.get('wick_lower_pct'),
                'body_direction': i1m.get('body_direction'),
                'volume': i1m.get('volume'),
                'volume_sma20': i1m.get('volume_sma20'),
                'atr_1m': i1m.get('atr_1m'),
                'mecha_valida_short': i1m.get('mecha_valida_short'),
                'mecha_valida_long': i1m.get('mecha_valida_long'),
                'ema300_distancia_pct': i1m.get('ema300_distancia_pct'),
            },
            'contexto_15m': {
                'rsi': i15.get('rsi'),
                'adx': i15.get('adx'),
                'macd_hist': i15.get('macd_hist'),
                'atr': i15.get('atr'),
                'ema200_15m': i15.get('ema200_15m'),
                'ema50_15m': i15.get('ema50_15m'),
                'volume': i15.get('volume'),
                'volume_sma20': i15.get('volume_sma20'),
                'recent_high': i15.get('recent_high'),
                'recent_low': i15.get('recent_low'),
                'mfm_15m': i15.get('mfm_15m'),
                'mfm_sma5': i15.get('mfm_sma5'),
            },
            'contexto_4h': {
                'ema200_4h': i4h.get('ema200_4h'),
                'close': i4h.get('close'),
            },
        }

        # FASE 1: Ejecutar en testnet/real (solo LONG/SHORT)
        if (CONFIG.trading_mode in ('TESTNET', 'REAL') and
            direction in ('LONG', 'SHORT') and
            hasattr(self, 'executor') and self.executor):
            # B7: permitir un retry legitimo (limpiar debounce del executor)
            try:
                self.executor._grid_pending_creation.pop(symbol, None)
            except Exception:
                pass
            # F0.6.B: esperar confirmacion; NO transicionar a COOLDOWN aqui
            state.esperando_grid_ok = True
            state.grid_creado_ok = None
            state.grid_creado_motivo = None
            state.grid_creado_ts = time.time()
            try:
                await self.executor.queue.put({
                    'tipo': 'CREAR_GRID',
                    'symbol': symbol,
                    'direction': direction,
                    'params': params,
                    'price': price
                })
                print(f"  [FASE 1] {symbol} CREAR_GRID encolado, esperando confirmacion...")
            except Exception as e:
                # I19/I22: fallo de enqueue -> rechazo inmediato (sin bucle)
                state.esperando_grid_ok = False
                state.grid_creado_ok = False
                state.grid_creado_motivo = f'enqueue_error: {e}'
                print(f"  [FASE 1] {symbol} error enqueue: {e}")
            return

        # I19: sin executor (learning-only) o direccion no LONG/SHORT:
        # comportamiento actual + cooldown real (F0.6.A / I27)
        state.estado = 'COOLDOWN'
        state.cooldown_hasta = int(datetime.now(pytz.UTC).timestamp() * 1000) + 900_000
        print(f"  [ESTADO] {symbol} -> COOLDOWN (sin executor, cooldown 15m)")

    # ═══════════════════════════════════════════════════════════════════════════════
    # CALCULO DE PARAMETROS DEL GRID
    # ═══════════════════════════════════════════════════════════════════════════════
    def calcular_parametros_grid_blindado(self, price, direction, atr, i15, i4h, symbol, state) -> tuple:
        # FIX V7.1: En testnet, relajar motor para neutrales
        if direction == 'NEUTRAL' and CONFIG.trading_mode == 'TESTNET':
            min_dist_pct_override = 0.10  # 0.10% en testnet, suficiente para fees
        else:
            min_dist_pct_override = None

        rechazos = []
        recent_high = i15.get('recent_high', price * 1.02) if i15 else price * 1.02
        recent_low = i15.get('recent_low', price * 0.98) if i15 else price * 0.98

        atr_historico = self._atr_historico.get(symbol, [])
        if len(atr_historico) >= 20:
            atr_percentil_95 = np.percentile(atr_historico, CONFIG.grid_atr_percentil)
            atr_seguro = min(atr, atr_percentil_95)
        else:
            atr_seguro = min(atr, price * 0.05) if atr else price * 0.01

        atr_pct = (atr_seguro / price) * 100 if price > 0 else 0
        if atr_pct < 0.5:
            mult = CONFIG.grid_rango_mult_min
        elif atr_pct > 2.0:
            mult = CONFIG.grid_rango_mult_max
        else:
            mult = CONFIG.grid_rango_mult_min + (atr_pct - 0.5) * (CONFIG.grid_rango_mult_max - CONFIG.grid_rango_mult_min) / 1.5

        rango_total = atr_seguro * mult

        upper = price + (rango_total / 2)
        lower = price - (rango_total / 2)

        capital = state.capital_actual if state else CONFIG.grid_default_capital
        leverage = CONFIG.grid_default_leverage
        poder_total = capital * leverage
        notional_min = CONFIG.grid_notional_min

        max_grids_posibles = int(poder_total / notional_min)

        if max_grids_posibles < CONFIG.grid_min_grids:
            rechazos.append(f"Capital insuficiente: {max_grids_posibles} grids posibles, minimo {CONFIG.grid_min_grids}")
            return None, rechazos

        grid_count = min(max_grids_posibles, CONFIG.grid_max_grids_hard)

        max_grids_por_densidad = int(rango_total / (atr_seguro * CONFIG.grid_min_dist_atr))
        grid_count = min(grid_count, max(2, max_grids_por_densidad))
        grid_count = max(grid_count, CONFIG.grid_min_grids)
        
        # FASE 4.2: Limitar grids por perfil de moneda
        coin_cfg = get_coin_config(symbol)
        perfil_max = coin_cfg.get('grid_niveles_max', CONFIG.grid_max_grids_hard)
        grid_count = min(grid_count, perfil_max)

        step_usdt = rango_total / max(grid_count - 1, 1) if grid_count > 0 else 0
        step_pct = (step_usdt / price) * 100 if price > 0 else 0

        # FASE 2.5: Limitar grids para monedas caras (evita qty mínima inválida)
        if price > 100 and grid_count > 6:
            grid_count = 6
            step_usdt = rango_total / max(grid_count - 1, 1) if grid_count > 0 else 0
            step_pct = (step_usdt / price) * 100 if price > 0 else 0
            print(f"  [GRID] {symbol} Grid limitado a 6 por precio > $100")

        # FASE 2.5: Validar distancia mínima entre grids (breakeven real)
        min_dist_pct = 2 * CONFIG.grid_fee_rate * 100 + CONFIG.grid_slippage * 100 + 0.1
        effective_min_dist = min_dist_pct_override if min_dist_pct_override else min_dist_pct
        if step_pct < effective_min_dist:
            if not (direction == 'NEUTRAL' and CONFIG.trading_mode == 'TESTNET'):
                rechazos.append(f"step_pct {step_pct:.3f}% < min {effective_min_dist:.3f}%")
                return None, rechazos
            else:
                print(f"  [GRID] {symbol} TESTNET BYPASS: step_pct {step_pct:.3f}% < {effective_min_dist:.3f}%, forzando creación")

        # FASE 4: Breakeven honesto — entry y TP son LIMIT (maker en ambos lados).
        # slippage NO aplica al ciclo limit-limit (solo en abortos, ver Fix C).
        fee_maker = CONFIG.grid_fee_rate                     # 0.02%
        breakeven = CONFIG.breakeven_maker_pct               # PR-C: fuente única (2 × maker = 0.04%)
        # FASE 4.1 (V8.0): el objetivo debe cubrir el ratio mínimo exigido.
        # Si step < objetivo, comprimir niveles hasta el suelo operativo (5).
        ratio_min = CONFIG.grid_ratio_rentabilidad_min
        step_objetivo_pct = max(breakeven * ratio_min * 1.001, min_dist_pct)
        min_levels = max(2, getattr(CONFIG, 'grid_min_grids_operativo', 5))

        auto_compressed = False
        if CONFIG.grid_auto_compress and step_pct < step_objetivo_pct and grid_count > min_levels:
            step_usdt_objetivo = (step_objetivo_pct / 100) * price
            grid_count_nuevo = max(min_levels, int(rango_total / step_usdt_objetivo))

            if grid_count_nuevo < grid_count:
                grid_count = grid_count_nuevo
                step_usdt = rango_total / max(grid_count - 1, 1)
                step_pct = (step_usdt / price) * 100
                auto_compressed = True
                print(f"  [GRID] {symbol} Auto-compresion: {grid_count} grids -> step_pct {step_pct:.3f}% (objetivo {step_objetivo_pct:.3f}%)")

        # FASE 4: Exigir ratio mínimo de rentabilidad (step_pct / breakeven >= ratio_min)
        ratio_rentabilidad = step_pct / breakeven if breakeven > 0 else 0
        bypass_testnet = (
            CONFIG.trading_mode == 'TESTNET'
            and getattr(CONFIG, 'grid_ratio_bypass_testnet', False)
        )
        if ratio_rentabilidad < ratio_min:
            if bypass_testnet:
                print(f"  [GRID] {symbol} TESTNET BYPASS ratio {ratio_rentabilidad:.2f} < {ratio_min:.1f} "
                      f"(step {step_pct:.3f}% / breakeven {breakeven:.3f}%)")
            else:
                rechazos.append(
                    f"Ratio rentabilidad {ratio_rentabilidad:.2f} < mín {ratio_min} "
                    f"(step {step_pct:.3f}% / breakeven {breakeven:.3f}%). Fees devorarían la ganancia")
                return None, rechazos

        if step_pct < breakeven and not bypass_testnet:
            rechazos.append(f"step_pct {step_pct:.3f}% < breakeven {breakeven:.3f}%. Grid imposible de rentabilizar")
            return None, rechazos

        posicion = (price - lower) / rango_total if rango_total > 0 else 0.5
        posicion_alerta = False
        if posicion > CONFIG.grid_posicion_alerta_max or posicion < CONFIG.grid_posicion_alerta_min:
            posicion_alerta = True
            print(f"  [GRID] {symbol} Posicion en rango extrema: {posicion:.1%}")

        rentable = ratio_rentabilidad >= ratio_min or bypass_testnet

        qty_por_orden = round(poder_total / grid_count / price, 4) if grid_count > 0 and price > 0 else 0

        # FASE 2.5: Validar qty mínima para monedas > $100 (solo si no es grid neutral)
        if qty_por_orden < 1.0 and price > 100 and direction != 'NEUTRAL':
            rechazos.append(f"Qty {qty_por_orden:.3f} < 1.0 para moneda > $100")
            return None, rechazos

        return {
            'direction': direction,
            'upper_limit': round(float(upper), 4),
            'lower_limit': round(float(lower), 4),
            'grid_count': grid_count,
            'step_usdt': round(float(step_usdt), 4),
            'step_pct': round(float(step_pct), 3),
            'breakeven_pct': round(breakeven, 3),
            'ratio_rentabilidad': round(ratio_rentabilidad, 2),
            'capital_sugerido': capital,
            'apalancamiento_sugerido': leverage,
            'notional_por_orden': round(poder_total / grid_count, 2) if grid_count > 0 else 0,
            'qty_por_orden': qty_por_orden,
            'margen_sobre_breakeven': round(step_pct - breakeven, 3),
            'rentable': rentable,
            'posicion_en_rango': round(float(posicion), 2),
            'recent_high': round(float(recent_high), 4),
            'recent_low': round(float(recent_low), 4),
            'auto_compressed': auto_compressed,
            'step_objetivo_pct': round(step_objetivo_pct, 3),
            'ratio_bypass_testnet': bypass_testnet,
            'posicion_extrema': posicion_alerta,
            'atr_seguro': round(float(atr_seguro), 6),
            'rango_mult': round(float(mult), 2),
        }, rechazos
    # ═══════════════════════════════════════════════════════════════════════════════
    # CIRCUIT BREAKER Y METODOS AUXILIARES
    # ═══════════════════════════════════════════════════════════════════════════════
    async def _activar_circuit_breaker(self, symbol: str):
        state = self.states[symbol]
        state.circuit_breaker_activo = True
        pausa_ms = CONFIG.circuit_breaker_pausa_seg * 1000
        state.circuit_breaker_hasta = int(datetime.now(pytz.UTC).timestamp() * 1000) + pausa_ms

        state.capital_actual = max(
            CONFIG.grid_default_capital * CONFIG.circuit_breaker_reduccion_capital,
            CONFIG.grid_notional_min * CONFIG.grid_min_grids / CONFIG.grid_default_leverage
        )

        print(f"  [CB] {symbol} CIRCUIT BREAKER ACTIVADO | Pausa: {CONFIG.circuit_breaker_pausa_seg}s | "
              f"Capital reducido: ${state.capital_actual:.2f}")

        # Forzar estado de la máquina a COOLDOWN (bloquea nuevos disparos)
        estado_previo = state.estado
        state.estado = 'COOLDOWN'
        state.velas_confirmacion = 0
        state.filtro_macro_aprobado = False
        state.direccion_filtro = None
        state.armed_timestamp = 0
        print(f"  [CB] {symbol} Estado forzado a COOLDOWN (era: {estado_previo})")

        if self.audit_logger:
            await self.audit_logger.log_cambio_estado(
                symbol=symbol,
                de=estado_previo,
                a='COOLDOWN',
                direccion=state.direccion_ultima_valida,
                score_macro=0,
                contexto_macro={'razon': 'Circuit Breaker activado'}
            )
            state._prev_estado = 'COOLDOWN'

        # V5.9.2 MEJORA #9: Si CB afecta grid neutral, abortar grid activo
        if CONFIG.circuit_breaker_afecta_grid_neutral and estado_previo == 'NEUTRAL_GRID':
            state.neutral_grid_timestamp = 0
            state.grid_params_neutral = None
            print(f"  [CB] {symbol} Grid neutral ABORTADO por Circuit Breaker")
            if self.audit_logger:
                await self.audit_logger.log_evento_grid_simulacion(
                    symbol=symbol, tipo='NEUTRAL_GRID_ABORT', grid_id=0,
                    evento_simulacion={'razon': 'circuit_breaker'}, pnl_acumulado=0.0
                )
            await self._enviar_aborto_seguro(symbol, 'circuit_breaker')

        if self.audit_logger:
            await self.audit_logger.log_circuit_breaker(
                symbol=symbol,
                direccion=state.direccion_filtro or state.direccion_ultima_valida,
                rechazos=[f"{state.disparos_consecutivos} disparos en perdida"]
            )

        await self._enviar_aborto_seguro(symbol, 'circuit_breaker')
                
        await self.emitir_alerta(symbol, 'CIRCUIT_BREAKER', state.direccion_filtro or 'NEUTRAL', 0,
                                 [f"{state.disparos_consecutivos} disparos en perdida"], None, 0)

    def _get_current_15m_timestamp(self) -> int:
        now = datetime.now(pytz.UTC)
        minute_15m = (now.minute // 15) * 15
        ts = now.replace(minute=minute_15m, second=0, microsecond=0)
        return int(ts.timestamp() * 1000)

    def _calcular_score_macro(self, i15: dict) -> int:
        score = 0
        if i15.get('adx', 0) >= 25:
            score += 25
        rsi = i15.get('rsi', 50)
        if 45 <= rsi <= 80:
            score += 20
        atr_pct = (i15.get('atr', 0) / i15.get('close', 1)) * 100
        if 0.15 <= atr_pct <= 2.0:
            score += 15
        vol_ratio = i15.get('volume', 0) / max(i15.get('volume_sma20', 1), 1)
        if vol_ratio >= 1.0:
            score += 10
        return min(100, score)

    def _calcular_score_disparo(self, i1m: dict, direction: str) -> int:
        score = 50

        if direction == 'SHORT':
            score += min(i1m.get('wick_upper_pct', 0) * 2, 20)
            if i1m['rsi_7'] > 80:
                score += 15
            elif i1m['rsi_7'] > 75:
                score += 10
            vol_sma = i1m.get('volume_sma20') or i1m['volume'] or 1
            vol_ratio = i1m['volume'] / vol_sma
            if vol_ratio > 1.5:
                score += 5
            atr1m = i1m.get('atr_1m', 0)
            if atr1m and i1m['close'] > 0:
                atr_pct = (atr1m / i1m['close']) * 100
                wick_pct = i1m.get('wick_upper_pct', 0)
                if wick_pct > atr_pct * 0.8:
                    score += 5

        elif direction == 'LONG':
            score += min(i1m.get('wick_lower_pct', 0) * 2, 20)
            if i1m['rsi_7'] < 20:
                score += 15
            elif i1m['rsi_7'] < 25:
                score += 10
            vol_ratio = i1m['volume'] / i1m.get('volume_sma20', i1m['volume'])
            if vol_ratio > 1.5:
                score += 5
            atr1m = i1m.get('atr_1m', 0)
            if atr1m and i1m['close'] > 0:
                atr_pct = (atr1m / i1m['close']) * 100
                wick_pct = i1m.get('wick_lower_pct', 0)
                if wick_pct > atr_pct * 0.8:
                    score += 5

        return min(100, score)

    async def emitir_alerta(self, symbol, tipo, direction, score, rechazos, params, price):
        evento = {
            'symbol': symbol,
            'tipo': tipo,
            'direction': direction,
            'score': score,
            'rechazos': rechazos,
            'params': params,
            'price': price,
            'timestamp': datetime.now(pytz.UTC).isoformat(),
            'estado_maquina': self.states[symbol].estado,
            'indicadores_15m': self.indicadores_15m.get(symbol, {})  # V6.0: Para notificaciones enriquecidas
        }
        await self.queue_out.put(evento)
