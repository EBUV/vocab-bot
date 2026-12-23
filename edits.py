import asyncio
import os
import re
from contextlib import closing

lock = asyncio.Lock()


def target(text, new):
    if not new.strip():
        return None
    text = text.rsplit("\n\n---\n\n❓ ", 1)
    text = "❓ " + text[1] if len(text) == 2 else text[0]
    match = re.fullmatch(r"❓ (.+)\n\n📈 Current progress: -?\d+\n📚 Words due now: \d+", text, re.S)
    if match:
        return match[1], None
    q, sep, a = text.partition("\n\n\n")
    if sep and q and a:
        return q, a


async def write_sheet(row, new):
    import aiohttp
    url = os.environ["EDIT_URL"]
    secret = os.environ["EDIT_SECRET"]
    if not secret or not re.fullmatch(r"https://script.google.com/macros/s/[\w-]+/exec", url):
        return False
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as client:
        async with client.post(url, json=dict(row, new=new, secret=secret)) as response:
            return response.status == 200 and (await response.json()).get("ok") is True


async def edit_question(text, new):
    pair = target(text, new)
    if not pair:
        return
    from db import get_connection
    q, a = pair
    new = new.strip()
    if len(new) > 1000 or new.startswith("=") or "\n" in new or new == q:
        return "Пришли новую формулировку одной строкой до 1000 символов."
    async with lock:
        with closing(get_connection()) as db:
            rows = db.execute("SELECT sheet_row, question, answer FROM words WHERE question=? "
                              "AND (? IS NULL OR answer=?) LIMIT 2", (q, a, a)).fetchall()
        if len(rows) != 1:
            return "Не удалось однозначно определить карточку. Ничего не изменено."
        row = dict(rows[0])
        try:
            if not await write_sheet(row, new):
                return "Таблица не подтвердила правку. База бота не изменена."
        except Exception:
            return "Нет подтверждения от Google. Проверь таблицу и повтори правку."
        try:
            with closing(get_connection()) as db, db:
                updated = db.execute("UPDATE words SET question=? WHERE sheet_row=? AND question IN (?,?) AND answer=?",
                                     (new, row["sheet_row"], q, new, row["answer"]))
                if updated.rowcount != 1:
                    return "Таблица обновлена. База изменилась, повтори экспорт из таблицы."
                db.execute("UPDATE mistakes SET question=? WHERE question=? AND answer=?", (new, q, row["answer"]))
        except Exception:
            return "Таблица обновлена. Для обновления базы повтори экспорт из таблицы."
        return "✅ Вопрос обновлён в таблице и базе бота."
