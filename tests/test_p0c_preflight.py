"""
tests/test_p0c_preflight.py — P0-C (2026-11-30)

Si el símbolo ya tiene una posición (LONG o SHORT) sin grid dueño, la creación
de un grid neutral debe bloquearse antes de tocar órdenes/niveles.
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import executor as ex  # noqa: E402


class _FakeClient:
    def __init__(self, amt='10'):
        self.amt = amt

    def futures_position_information(self, symbol):
        return [
            {'positionSide': 'LONG', 'positionAmt': self.amt},
            {'positionSide': 'SHORT', 'positionAmt': '0'},
        ]


class _Stub(ex.GridExecutor):
    def __init__(self, amt='10'):
        self._grids = {}
        self._grid_creation_locks = {}
        self._hedge_mode = True
        self.client = _FakeClient(amt)

    async def _api_call(self, coro):
        return await coro

    async def _verificar_grid_existente_en_binance(self, symbol):
        raise AssertionError('P0-C no bloqueó: siguió a verificar órdenes')

    async def _notificar_rechazo(self, *a, **k):
        raise AssertionError('P0-C no debe llegar a _notificar_rechazo')


async def _run():
    stub = _Stub(amt='10')
    await ex.GridExecutor._crear_grid_neutral_locked(
        stub, 'TESTUSDT', {'grid_count': 6}, 100.0)
    print('  [OK] P0-C: posición existente -> creación de grid bloqueada')


def main():
    asyncio.run(_run())
    print('P0-C preflight: PASS')


if __name__ == '__main__':
    main()
