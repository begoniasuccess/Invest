"""Regression: local PDF embeds are strictly scoped and printable as pages."""
from pathlib import Path
from urllib.parse import quote
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from dashboard import journal_media as m
from dashboard import journal_service as s

@pytest.fixture
def client(tmp_path,monkeypatch):
    monkeypatch.setattr(m,'ROOT',tmp_path/'journal_media')
    app=FastAPI()
    app.include_router(m.router)
    return TestClient(app)

def test_pdf_shortcode_and_usage():
    url='/api/journal-media/files/'+quote('研究報告.pdf')
    body='前言\n\n@[PDF]('+url+')\n\n結語'
    html=s.render_markdown(body)
    assert 'journal-pdf-embed' in html
    assert 'pdf-view/' in html
    assert 'data-pdf-url=' in html
    assert '研究報告.pdf' in m.media_names(body)
    assert '<iframe' not in s.render_markdown('@[PDF](https://evil.example/test.pdf)')
    assert '<iframe' not in s.render_markdown('@[PDF](/api/journal-media/files/../../x.pdf)')

def test_pdf_download_vs_inline_and_pages(client):
    fitz=pytest.importorskip('fitz')
    root=m.media_root();name='研究報告.pdf';path=root/name
    doc=fitz.open()
    page=doc.new_page(width=595,height=842)
    page.insert_text((70,70),'Trading journal PDF preview')
    doc.save(path);doc.close()
    dl=client.get('/api/journal-media/files/'+quote(name))
    assert dl.status_code==200 and 'attachment' in dl.headers['content-disposition']
    shown=client.get('/api/journal-media/pdf-view/'+quote(name))
    assert shown.status_code==200 and 'inline' in shown.headers['content-disposition']
    count=client.get('/api/journal-media/pdf-pages/'+quote(name))
    assert count.json()=={'pages':1}
    png=client.get('/api/journal-media/pdf-pages/'+quote(name)+'/0')
    assert png.status_code==200 and png.content.startswith(b'\x89PNG\r\n\x1a\n')
    assert client.get('/api/journal-media/pdf-pages/'+quote(name)+'/1').status_code==404
    assert client.get('/api/journal-media/pdf-view/test.png').status_code==404
