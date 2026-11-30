#!/usr/bin/env bash
# scripts/clean_slate_testnet.sh — P0-A clean slate (2026-11-30)
#
# 1) Detiene bot_monitor
# 2) Marca los grids TESTNET ACTIVO/CIERRE_FALLIDO como CERRADO en MySQL
# 3) Deja el bot DETENIDO para que cierres manualmente TODAS las órdenes
#    y posiciones en Binance Testnet
# 4) Al terminar, arranca el bot: sudo systemctl start bot_monitor
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== CLEAN SLATE TESTNET =="
echo "Esto detendrá bot_monitor y marcará los grids TESTNET como CERRADO."
echo "NO cierra órdenes/posiciones en Binance; eso lo harás manualmente."
echo
python scripts/clean_slate_testnet.py
echo
read -r -p "¿Continuar con stop + UPDATE en DB? [y/N] " ok
case "$ok" in
  y|Y) ;;
  *) echo "Cancelado."; exit 1 ;;
esac

echo "[1/2] Deteniendo bot_monitor..."
sudo systemctl stop bot_monitor

echo "[2/2] Marcando grids y órdenes en DB..."
python scripts/clean_slate_testnet.py --apply

echo
echo "Bot DETENIDO y DB limpia."
echo "AHORA, en Binance Testnet:"
echo "  1. Cancela TODAS las órdenes abiertas."
echo "  2. Cierra TODAS las posiciones (Market / reduceOnly)."
echo "  3. Verifica que no quede ninguna posición ni orden."
echo
echo "Cuando termines: sudo systemctl start bot_monitor"
