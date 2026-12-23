import asyncio, sqlite3, sys, types
from unittest.mock import AsyncMock, patch
import edits

def connect():
    db = sqlite3.connect("file:edittest?mode=memory&cache=shared", uri=True)
    db.row_factory = sqlite3.Row
    return db

def test_replies():
    db = connect()
    db.executescript("""CREATE TABLE words(sheet_row,question,answer,progress);
    CREATE TABLE mistakes(question,answer);
    INSERT INTO words VALUES(2,'искупление','die Sühne',5);
    INSERT INTO mistakes VALUES('искупление','die Sühne');""")
    with patch.dict(sys.modules, db=types.SimpleNamespace(get_connection=connect)), patch.object(edits,'write_sheet',AsyncMock(return_value=True)) as send:
        def run(text,new):
            return asyncio.run(edits.edit_question(text,new))
        msg='искупление\n\n\ndie Sühne'
        assert run(msg,'atonement (S...)').startswith('✅')
        assert not run(msg,'правка').startswith('✅')
        card='❓ atonement (S...)\n\n📈 Current progress: 5\n📚 Words due now: 1'
        send.return_value=False
        assert not run(card,'покаяние').startswith('✅')
        send.return_value=True
        assert run('previous\n\n---\n\n'+card,'покаяние').startswith('✅')
        assert tuple(db.execute('select * from words').fetchone())==(2,'покаяние','die Sühne',5)
        assert db.execute('select question from mistakes').fetchone()[0]=='покаяние'
    db.close()

if __name__ == '__main__':
    test_replies()
    print('OK')

