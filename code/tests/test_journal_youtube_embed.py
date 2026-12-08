from dashboard.journal_service import render_markdown, youtube_video_id

GOOD='dQw4w9WgXcQ'

def test_allowed_youtube_hosts_and_shapes():
    for url in (f'https://youtu.be/{GOOD}', f'https://www.youtube.com/watch?v={GOOD}',
                f'https://m.youtube.com/shorts/{GOOD}',f'https://youtube.com/live/{GOOD}',
                f'https://www.youtube-nocookie.com/embed/{GOOD}'):
        assert youtube_video_id(url)==GOOD
        html=render_markdown(f'@[YouTube]({url})')
        assert f'https://www.youtube-nocookie.com/embed/{GOOD}' in html
        assert html.count('<iframe')==1

def test_youtube_disallowed_hosts_protocols_and_injection():
    for url in (f'https://youtube.com.evil.org/watch?v={GOOD}',f'http://youtu.be/{GOOD}',
                f'https://user:pass@youtu.be/{GOOD}',f'https://youtu.be/{GOOD}evil',
                'https://example.org/watch?v=dQw4w9WgXcQ',
                f'https://youtu.be/{GOOD}?x=<script>'):
        assert youtube_video_id(url) is None or '<script>' in url
        html=render_markdown(f'@[YouTube]({url})')
        assert '<iframe' not in html

def test_inline_code_and_fenced_examples_not_embedded():
    snippet=f'@[YouTube](https://youtu.be/{GOOD})'
    for markdown in ('`'+snippet+'`','```md\n'+snippet+'\n```'):
        assert '<iframe' not in render_markdown(markdown)

def test_existing_markdown_image_and_local_media_unchanged():
    html=render_markdown('**加粗**\n\n![圖片](https://example.com/photo.png)')
    assert '<strong>加粗</strong>' in html
    assert '<img' in html and 'example.com/photo.png' in html
