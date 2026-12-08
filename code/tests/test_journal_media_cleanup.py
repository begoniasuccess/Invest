from unittest.mock import MagicMock
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from dashboard import journal_media as m, paper_trade_service as p

@pytest.fixture
def setup_media(tmp_path, monkeypatch):
    monkeypatch.setattr(m, 'ROOT', tmp_path/'journal_media')
    db = {'body': []}
    monkeypatch.setattr(p, 'connection', lambda: MagicMock())
    monkeypatch.setattr(p, 'cursor', lambda conn: MagicMock())
    def many(cur, sql):
        if 'SELECT body' in sql: return [{'body': text} for text in db['body']]
        if 'SELECT id,title,journal_date,body' in sql: return [{'id':1,'title':'test','journal_date':'2026-11-23','body':text} for text in db['body']]
        raise ValueError(sql)
    monkeypatch.setattr(p, 'many', many)
    app=FastAPI();app.include_router(m.router)
    return TestClient(app), db

def test_lock_survives_listing_and_cleanup(setup_media):
    client, db=setup_media
    root=m.media_root()
    for name in ['used.pdf','locked.pdf','unused.pdf']: (root/name).write_bytes(b'pdf')
    db['body']=['[report](/api/journal-media/files/used.pdf)']
    r=client.put('/api/journal-media/lock/locked.pdf',json={'locked':True})
    assert r.status_code==200 and r.json()['locked'] is True
    assert client.delete('/api/journal-media/files/locked.pdf').status_code==409
    info={x['name']:x for x in client.get('/api/journal-media').json()['items']}
    assert info['locked.pdf']['locked'] and not info['unused.pdf']['locked']
    preview=client.get('/api/journal-media/cleanup-preview').json()
    assert [x['name'] for x in preview['items']]==['unused.pdf']
    assert preview['locked_count']==1 and preview['used_count']==1
    assert client.post('/api/journal-media/cleanup',json={'names':['unused.pdf']}).json()['count']==1
    assert not (root/'unused.pdf').exists()
    assert (root/'used.pdf').exists() and (root/'locked.pdf').exists()
    assert client.put('/api/journal-media/lock/locked.pdf',json={'locked':False}).json()['locked'] is False
    assert [x['name'] for x in client.get('/api/journal-media/cleanup-preview').json()['items']]==['locked.pdf']

def test_stale_preview_rejected_and_locked_cannot_be_deleted(setup_media):
    client, db=setup_media
    root=m.media_root()
    (root/'a.pdf').write_bytes(b'a')
    names=[x['name'] for x in client.get('/api/journal-media/cleanup-preview').json()['items']]
    db['body']=['[link](/api/journal-media/files/a.pdf)']
    assert client.post('/api/journal-media/cleanup',json={'names':names}).status_code==409
    assert (root/'a.pdf').exists()
    db['body']=[]
    client.put('/api/journal-media/lock/a.pdf',json={'locked':True})
    assert client.post('/api/journal-media/cleanup',json={'names':names}).status_code==409
    assert client.post('/api/journal-media/cleanup',json={'names':[]}).status_code==200
    assert (root/'a.pdf').exists()

def test_reject_invalid_cleanup_names(setup_media):
    client,_=setup_media
    assert client.post('/api/journal-media/cleanup',json={'names':['../a.pdf']}).status_code==400
    assert client.post('/api/journal-media/cleanup',json={'names':['a.pdf','a.pdf']}).status_code==400
