"""
tests/test_fill_idempotency.py — P0-B (2026-11-27)

1) Dos llamadas concurrentes a _procesar_fills_pendientes no aplican dos veces
   el mismo fill a posicion_neta (lock por grid).
2) Un fill ya contabilizado en pnl_eventos (p.ej. cierre directo) se marca y
   NO vuelve a tocar posicion_neta (idempotencia por trade_id).
"""
import asyncio
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import executor as ex  # noqa: E402


class _Stub(ex.GridExecutor):
    def __init__(self):
        self._fill_locks = {}
        self.learning_engine = None
        self.aplicadas = 0

    async def _on_fill_real(self, **kw):
        self.aplicadas += 1
        kw['state'].posicion_neta += Decimal(str(kw['qty']))
        return None

    def _registrar_fee(self, fee):
        pass


def _state():
    return SimpleNamespace(
        activa=True, grid_mode='NEUTRAL', grid_id=99, symbol='TESTUSDT',
        posicion_neta=Decimal('0'), pnl_real=Decimal('0'),
        fees_real=Decimal('0'), ordenes={}, engine_version=1,
        grid_engine=None,
        grid_state=SimpleNamespace(activa=True, fees_totales=Decimal('0'),
                                   posiciones=[]),
    )


async def _run():
    state = _state()
    stub = _Stub()
    fills = [{
        'id': 1, 'timestamp_ms': 1700000000000, 'price': 100.0,
        'qty': 2.0, 'commission': 0.01, 'side': 'BUY',
        'binance_order_id': 'O1', 'binance_trade_id': 'T1',
        'realized_pnl': 0.0, 'commission_asset': 'USDT',
    }]
    procesados = set()
    pnl = set()
    marcados = []

    async def _cargar(grid_id):
        return [dict(f) for f in fills if f['id'] not in procesados]

    async def _ordenes(grid_id):
        return [{'binance_order_id': 'O1', 'status': 'NEW',
                 'tipo_orden': 'ENTRY', 'quantity': 2.0}]

    async def _marcar(fid, pos):
        procesados.add(fid)
        marcados.append((fid, pos))

    async def _existe(tid):
        return str(tid) in pnl

    async def _guardar(**kw):
        pnl.add(str(kw['binance_trade_id']))
        return True

    orig = (ex.cargar_fills_sin_procesar, ex.cargar_ordenes_por_grid,
            ex.marcar_fill_procesado, ex.pnl_evento_existe,
            ex.guardar_pnl_evento)
    ex.cargar_fills_sin_procesar = _cargar
    ex.cargar_ordenes_por_grid = _ordenes
    ex.marcar_fill_procesado = _marcar
    ex.pnl_evento_existe = _existe
    ex.guardar_pnl_evento = _guardar
    try:
        # 1) Dos tareas concurrentes, mismo fill.
        await asyncio.gather(
            ex.GridExecutor._procesar_fills_pendientes(stub, 'TESTUSDT', state),
            ex.GridExecutor._procesar_fills_pendientes(stub, 'TESTUSDT', state),
        )
        assert stub.aplicadas == 1, f'aplicadas={stub.aplicadas}'
        assert state.posicion_neta == Decimal('2.0'), state.posicion_neta
        assert len(pnl) == 1, pnl
        assert state.fees_real == Decimal('0.01'), state.fees_real

        # 2) El fill reaparece como no procesado pero ya está en pnl_eventos
        #    (caso cierre directo -> poll posterior).
        procesados.clear()
        await ex.GridExecutor._procesar_fills_pendientes(stub, 'TESTUSDT', state)
        assert stub.aplicadas == 1, f're-aplicado: {stub.aplicadas}'
        assert state.posicion_neta == Decimal('2.0'), state.posicion_neta
        assert len(pnl) == 1, pnl
        assert any(pos == 'YA_CONTABILIZADO' for _, pos in marcados), marcados
    finally:
        (ex.cargar_fills_sin_procesar, ex.cargar_ordenes_por_grid,
         ex.marcar_fill_procesado, ex.pnl_evento_existe,
         ex.guardar_pnl_evento) = orig

    print('  [OK] P0-B: fill concurrente/repetido se aplica una sola vez')


def main():
    asyncio.run(_run())
    print('P0-B fill idempotency: PASS')


if __name__ == '__main__':
    main()
