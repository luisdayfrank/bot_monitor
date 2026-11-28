"""
tests/test_notifier_retry.py — P0-A (2026-11-27)

Un HTML inválido en Telegram (Can't parse entities) no debe perder la alerta:
se reintenta una vez en texto plano.
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import notifier_v5 as nv  # noqa: E402
from config import CONFIG  # noqa: E402


class _FakeBot:
    def __init__(self):
        self.calls = []

    async def send_message(self, **kw):
        self.calls.append(kw)
        if kw.get('parse_mode') is not None:
            raise nv.BadRequest("Can't parse entities: unsupported start tag")
        return True


async def _run():
    n = object.__new__(nv.Notifier)
    n.bot = _FakeBot()
    n._send_sem = asyncio.Semaphore(1)
    old = CONFIG.telegram_chat_id
    CONFIG.telegram_chat_id = '123'
    try:
        ok = await n._enviar_con_reintentos('<b>ok</b>')
    finally:
        CONFIG.telegram_chat_id = old

    assert ok
    assert len(n.bot.calls) == 2, n.bot.calls
    assert n.bot.calls[0]['parse_mode'] is not None
    assert n.bot.calls[1]['parse_mode'] is None
    print('  [OK] P0-A: HTML inválido -> fallback texto plano')


def main():
    asyncio.run(_run())
    print('P0-A notifier retry: PASS')


if __name__ == '__main__':
    main()
