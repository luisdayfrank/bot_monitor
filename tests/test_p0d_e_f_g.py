"""
tests/test_p0d_e_f_g.py — fixes post-auditoría 2026-12-01

P0-D: latch diario (una alerta/abort) + bloqueo de creación de grids.
P0-F: cancelar TP previo por pos_id aunque el linkage esté stale/None.
P0-G: marcar órdenes abiertas de un grid como CANCELED al cerrar.
"""
import asyncio
import sys
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import database_v5 as db  # noqa: E402
import executor as ex  # noqa: E402


class _Cursor:
    async def fetchone(self):
        return (-20.0,)


class _FakeDB:
    async def execute(self, sql):
        return _Cursor()


class _Notifier:
    def __init__(self):
        self.n = 0

    async def enviar_telegram(self, msg):
        self.n += 1


class _DStub(ex.GridExecutor):
    def __init__(self):
        self._grids = {'TESTUSDT': SimpleNamespace(
            activa=True, pnl_real=Decimal('0'), fees_real=Decimal('0'))}
        self._limite_perdida_dia = ""
        self.notifier = _Notifier()
        self.abortos = 0
        self.signal_states = {
            'AAAUSDT': SimpleNamespace(
                estado='NEUTRAL_GRID', _prev_estado='MONITOREO',
                neutral_grid_timestamp=1, grid_params_neutral={},
                filtro_macro_aprobado=True, direccion_filtro='LONG'),
            'BBBUSDT': SimpleNamespace(estado='ARMED', _prev_estado='MONITOREO'),
        }

    async def _abortar_grid(self, symbol, razon):
        self.abortos += 1


async def _test_p0d_latch():
    async def _fake_get_db():
        return _FakeDB()

    orig = db._get_db
    db._get_db = _fake_get_db
    try:
        stub = _DStub()
        await ex.GridExecutor._verificar_limite_perdida(stub)
        await ex.GridExecutor._verificar_limite_perdida(stub)
    finally:
        db._get_db = orig

    assert stub.notifier.n == 1, f'alertas={stub.notifier.n}'
    assert stub.abortos == 1, f'abortos={stub.abortos}'
    assert stub._limite_perdida_dia == time.strftime('%Y-%m-%d')
    assert stub.signal_states['AAAUSDT'].estado == 'MONITOREO'
    assert stub.signal_states['BBBUSDT'].estado == 'MONITOREO'
    print('  [OK] P0-D/I: límite una vez + reset de todos los SignalState')


class _BlockStub(ex.GridExecutor):
    def __init__(self):
        self._grid_creation_locks = {}
        self._grids = {}
        self._ultimo_rechazo = {}
        self._limite_perdida_dia = time.strftime('%Y-%m-%d')
        self.signal_states = {'TESTUSDT': SimpleNamespace(
            estado='NEUTRAL_GRID', _prev_estado='MONITOREO',
            neutral_grid_timestamp=1, grid_params_neutral={},
            filtro_macro_aprobado=True, direccion_filtro='LONG')}

    async def _verificar_grid_existente_en_binance(self, symbol):
        raise AssertionError('P0-D no bloqueó: siguió a verificar órdenes')


async def _test_p0d_block():
    stub = _BlockStub()
    await ex.GridExecutor._crear_grid_neutral_locked(
        stub, 'TESTUSDT', {'grid_count': 6}, 100.0)
    assert stub.signal_states['TESTUSDT'].estado == 'MONITOREO'
    print('  [OK] P0-D: creación neutral bloqueada y SignalState -> MONITOREO')


class _FakeClient:
    def __init__(self):
        self.cancelados = []

    def futures_cancel_order(self, **kw):
        self.cancelados.append(kw)


class _FStub(ex.GridExecutor):
    def __init__(self):
        self.client = _FakeClient()
        self._cancelaciones_propias = set()

    async def _api_call(self, coro):
        return await coro


async def _test_p0f_cancel_tp():
    stub = _FStub()
    state = SimpleNamespace(
        symbol='TESTUSDT',
        grid_state=SimpleNamespace(ordenes_tp_pendientes={'p1': 'OLD'}))
    pos = SimpleNamespace(id='p1', orden_cierre_id=None)
    await ex.GridExecutor._cancelar_tp_si_existe(stub, state, pos)
    assert stub.client.cancelados and stub.client.cancelados[0]['orderId'] == 'OLD'
    assert state.grid_state.ordenes_tp_pendientes == {}
    assert pos.orden_cierre_id is None

    state2 = SimpleNamespace(
        symbol='TESTUSDT',
        grid_state=SimpleNamespace(ordenes_tp_pendientes={}))
    pos2 = SimpleNamespace(id='p2', orden_cierre_id='OLD2')
    await ex.GridExecutor._cancelar_tp_si_existe(stub, state2, pos2)
    assert stub.client.cancelados[-1]['orderId'] == 'OLD2'
    assert pos2.orden_cierre_id is None
    print('  [OK] P0-F: TP previo cancelado por linkage o tracking, y limpiado')


async def _test_p0g_orders():
    llamadas = []

    async def _fake_exec(sql, params=()):
        llamadas.append((sql, params))

    orig = db._execute_with_retry
    db._execute_with_retry = _fake_exec
    try:
        await db.marcar_ordenes_grid_canceladas(123)
    finally:
        db._execute_with_retry = orig

    assert llamadas, 'no llamó a _execute_with_retry'
    sql, params = llamadas[0]
    assert 'UPDATE grid_ejecucion_ordenes' in sql
    assert params == ('CANCELED', 123), params
    print('  [OK] P0-G: órdenes abiertas marcadas CANCELED al cerrar')


async def main():
    await _test_p0d_latch()
    await _test_p0d_block()
    await _test_p0f_cancel_tp()
    await _test_p0g_orders()
    print('P0-D/E/F/G fixes: PASS')


if __name__ == '__main__':
    asyncio.run(main())
