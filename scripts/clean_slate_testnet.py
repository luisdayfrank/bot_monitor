#!/usr/bin/env python3
"""
scripts/clean_slate_testnet.py — P0-A clean slate (2026-11-30)

Marca como CERRADOS los grids TESTNET que están ACTIVO o CIERRE_FALLIDO,
cancela en DB sus órdenes abiertas y sus niveles pendientes, y marca los
fills pendientes como procesados por CLEAN_SLATE.

NO cierra órdenes ni posiciones en Binance: eso se hace manualmente en
Binance Testnet después de detener el bot.

Uso (desde ~/bot_monitor, venv311):
  python scripts/clean_slate_testnet.py            # dry-run (no escribe)
  python scripts/clean_slate_testnet.py --apply    # aplica en MySQL
"""
import argparse
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from config import CONFIG  # noqa: E402

try:
    import aiomysql
except ImportError:
    print("ERROR: falta aiomysql. Ejecuta con el venv311 del bot.")
    raise SystemExit(2)

ESTADOS = ("ACTIVO", "CIERRE_FALLIDO")
DEFAULT_REASON = "clean_slate_2026-11-30"
OPEN_ORDER_STATUS = ("NEW", "PARTIALLY_FILLED", "PENDING", "OPEN")
OPEN_LEVEL_STATE = ("PENDING", "ACTIVE", "PENDING_REPLACE", "PARTIAL")


async def _main():
    ap = argparse.ArgumentParser(description="Clean slate de grids TESTNET")
    ap.add_argument("--apply", action="store_true",
                    help="Ejecuta los UPDATE (sin esto solo muestra el plan)")
    ap.add_argument("--mode", default="TESTNET",
                    help="trading_mode a limpiar (default TESTNET)")
    ap.add_argument("--reason", default=DEFAULT_REASON,
                    help="razon_cierre a escribir")
    args = ap.parse_args()

    conn = await aiomysql.connect(
        host=CONFIG.db_host,
        port=CONFIG.db_port,
        user=CONFIG.db_user,
        password=CONFIG.db_password,
        db=CONFIG.db_name,
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(
                "SELECT id, symbol, direction, estado, pnl_real, fees_real, "
                "created_at, closed_at FROM grid_ejecuciones "
                "WHERE trading_mode=%s AND estado IN (%s,%s) ORDER BY id",
                (args.mode, *ESTADOS))
            rows = await cur.fetchall()

            print(f"DB: {CONFIG.db_name} @ {CONFIG.db_host}")
            print(f"Grids {args.mode} en estados {ESTADOS}: {len(rows)}")
            for r in rows:
                print(f"  id={r['id']:>5} {r['symbol']:<12} "
                      f"{r['direction']:<7} {r['estado']:<14} "
                      f"pnl={float(r['pnl_real'] or 0):+.4f} "
                      f"fees={float(r['fees_real'] or 0):.4f} "
                      f"created={r['created_at']}")

            if not rows:
                print("No hay grids ACTIVO/CIERRE_FALLIDO.")
                if args.apply:
                    # P0-G one-time: limpiar órdenes NEW stale de grids ya
                    # cerrados/fallidos aunque no haya grids que cerrar.
                    await cur.execute(
                        "UPDATE grid_ejecucion_ordenes o "
                        "JOIN grid_ejecuciones g ON g.id = o.grid_ejecucion_id "
                        "SET o.status='CANCELED' "
                        "WHERE g.trading_mode=%s "
                        "AND g.estado IN ('CERRADO','CIERRE_FALLIDO') "
                        "AND o.status IN (%s,%s,%s,%s)",
                        (args.mode, *OPEN_ORDER_STATUS))
                    n_stale = cur.rowcount
                    await conn.commit()
                    print(f"Órdenes stale CANCELED: {n_stale}")
                return

            ids = [int(r["id"]) for r in rows]
            symbols = sorted({str(r["symbol"]) for r in rows})
            fmt = ",".join(["%s"] * len(ids))
            symfmt = ",".join(["%s"] * len(symbols))

            await cur.execute(
                f"SELECT status, COUNT(*) n FROM grid_ejecucion_ordenes "
                f"WHERE grid_ejecucion_id IN ({fmt}) GROUP BY status", ids)
            print("\nÓrdenes por status:")
            for r in await cur.fetchall():
                print(f"  {r['status']:<16} {r['n']}")

            await cur.execute(
                f"SELECT state, COUNT(*) n FROM grid_niveles "
                f"WHERE grid_ejecucion_id IN ({fmt}) GROUP BY state", ids)
            print("Niveles por state:")
            for r in await cur.fetchall():
                print(f"  {r['state']:<16} {r['n']}")

            await cur.execute(
                f"SELECT COUNT(*) n FROM fills_tracking "
                f"WHERE grid_ejecucion_id IN ({fmt}) AND procesado=0", ids)
            print("Fills pendientes:", (await cur.fetchone())["n"])

            if not args.apply:
                print("\nDRY-RUN: no se ha modificado nada.")
                print("Para aplicar: python scripts/clean_slate_testnet.py --apply")
                return

            # 1) Grids -> CERRADO con razón de clean slate
            await cur.execute(
                f"UPDATE grid_ejecuciones SET estado='CERRADO', "
                f"razon_cierre=CONCAT(COALESCE(razon_cierre,''), "
                f"IF(COALESCE(razon_cierre,'')='', '', ' | '), %s), "
                f"closed_at=IF(closed_at IS NULL, NOW(), closed_at) "
                f"WHERE id IN ({fmt}) AND estado IN (%s,%s)",
                (args.reason, *ids, *ESTADOS))
            n_grid = cur.rowcount

            # 2) Órdenes abiertas -> CANCELED (la cancelación real en Binance
            #    la hace el usuario después de detener el bot)
            await cur.execute(
                f"UPDATE grid_ejecucion_ordenes SET status='CANCELED' "
                f"WHERE grid_ejecucion_id IN ({fmt}) "
                f"AND status IN (%s,%s,%s,%s)",
                (*ids, *OPEN_ORDER_STATUS))
            n_orders = cur.rowcount

            # P0-G (one-time): limpiar también órdenes NEW stale de grids ya
            # cerrados/fallidos de TESTNET (backup: 2,455). No toca grids activos.
            await cur.execute(
                "UPDATE grid_ejecucion_ordenes o "
                "JOIN grid_ejecuciones g ON g.id = o.grid_ejecucion_id "
                "SET o.status='CANCELED' "
                "WHERE g.trading_mode=%s "
                "AND g.estado IN ('CERRADO','CIERRE_FALLIDO') "
                "AND o.status IN (%s,%s,%s,%s)",
                (args.mode, *OPEN_ORDER_STATUS))
            n_orders_stale = cur.rowcount

            # 3) Niveles abiertos -> CANCELLED (los FILLED se conservan)
            await cur.execute(
                f"UPDATE grid_niveles SET state='CANCELLED', order_id=NULL, "
                f"binance_order_id=NULL WHERE grid_ejecucion_id IN ({fmt}) "
                f"AND state IN (%s,%s,%s,%s)",
                (*ids, *OPEN_LEVEL_STATE))
            n_levels = cur.rowcount

            # 4) Fills pendientes -> procesados por CLEAN_SLATE
            await cur.execute(
                f"UPDATE fills_tracking SET procesado=1, "
                f"posicion_id='CLEAN_SLATE', fecha_procesamiento=NOW() "
                f"WHERE grid_ejecucion_id IN ({fmt}) AND procesado=0", ids)
            n_fills = cur.rowcount

            # 5) grid_estados legacy -> ABORTADO
            await cur.execute(
                f"UPDATE grid_estados SET estado='ABORTADO', "
                f"timestamp_fin=UNIX_TIMESTAMP() "
                f"WHERE estado='ACTIVO' AND symbol IN ({symfmt})", symbols)
            n_estados = cur.rowcount

            await conn.commit()

            print("\nAPLICADO:")
            print(f"  grid_ejecuciones CERRADO : {n_grid}")
            print(f"  órdenes CANCELED         : {n_orders}")
            print(f"  órdenes stale CANCELED   : {n_orders_stale}")
            print(f"  niveles CANCELLED        : {n_levels}")
            print(f"  fills CLEAN_SLATE        : {n_fills}")
            print(f"  grid_estados ABORTADO    : {n_estados}")
            if n_grid != len(ids):
                print(f"  ⚠️ esperaba {len(ids)} grids; se actualizaron {n_grid}")
    except Exception:
        await conn.rollback()
        raise
    finally:
        try:
            await conn.ensure_closed()
        except Exception:
            pass


if __name__ == "__main__":
    asyncio.run(_main())
