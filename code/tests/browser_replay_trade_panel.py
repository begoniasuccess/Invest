"""Optional Chromium integration test; run python tests/browser_replay_trade_panel.py.
Uses actual replay template, trading JS and CSS, with deterministic mock replay/API.
Requires playwright, jinja2 and a Chromium executable (CHROMIUM_PATH optional).
"""
import os, shutil, json
from pathlib import Path
from jinja2 import Environment
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1] / 'dashboard'
MOCK = r'''<script>
const initial=Date.parse('2026-11-10T08:45:00+08:00');
window.s={market:'tx_day',contract:'202611',start:'2026-11-10T08:45',end:'2026-11-10T13:46',now:initial,index:1,tickId:'1',tickTime:initial,price:39000,endMs:initial+1000000,playing:true};
window.pauses=0;window.requests=[];window.deferSync=false;window.deferOrder=false;window.failOrder=false;
window.ReplayTradeBridge={getState:()=>({...s}),pause:()=>{pauses++;s.playing=false;},setTradeMarkers(){}};
window.advanceTick=()=>{s.index++;s.tickId=String(s.index);s.now+=1000;s.tickTime=s.now;s.price++;window.ReplayPaper.onClock();};
window.setInterval=(fn)=>{window.poll=fn;return 1;};
let orders=[],trades=[];
function response(data){return {ok:true,json:async()=>data};}
function snapshot(b){return {run:{cursor_id:b.tick_id,cursor_time:new Date(b.clock_ms+8*3600000).toISOString().slice(0,19)},mark:39000+Number(b.tick_id)-1,orders:[...orders],trades:[...trades]};}
window.fetch=async(url,opts)=>{if(url.endsWith('/accounts'))return response([{id:1,name:'test'}]);if(url.includes('/runs?'))return response([{id:7,created_at:'2026-11-10T00:00:00Z'}]);const b=JSON.parse(opts.body);requests.push(b);if(b.action==='sync'&&deferSync)await new Promise(r=>window.releaseSync=r);if(b.action==='order'){if(deferOrder)await new Promise(r=>window.releaseOrder=r);if(failOrder)throw Error('network test');orders.push({id:orders.length+1,request_id:b.request_id,product:b.product,direction:b.direction,quantity:b.quantity,position_effect:b.position_effect,order_type:b.order_type,status:'FILLED'});trades.push({id:orders.length,order_id:orders.length,run_id:7,product:b.product,direction:b.direction,quantity:b.quantity,entry_time:'2026-11-10T08:45:00',entry_price:39000,actual:{net:0}});}if(b.action==='close_all'||b.action==='close')trades=trades.map(t=>!t.exit_time&&(b.action==='close_all'||t.id===b.item_id)?{...t,exit_time:'2026-11-10T08:45:05',exit_price:39005,exit_reason:'MANUAL',tick_points:5,actual:{net:250},comparison:{TX:{net:1000},MTX:{net:250},TMF:{net:50}}}:t);return response(snapshot(b));};
localStorage.setItem('investDashboard.paperTrade.account','1');
localStorage.setItem('investDashboard.paperTrade.run.'+JSON.stringify(['1',s.market,s.contract,s.start,s.end]),'7');
</script>'''

def main():
    import re
    template = (ROOT/'templates/replay.html').read_text(encoding='utf-8')
    html = Environment().from_string(template).render(default_date='2026-11-10',url_for=lambda _name,path:'/static'+path)
    # Isolate trading integration from real market chart and CDN. Keep the actual template and CSS.
    html = re.sub(r'<script\s+src="[^"]+"[^>]*></script>', '', html)
    html = re.sub(r'<link[^>]+https://cdn[^>]+>', '', html)
    html = re.sub(r'<link[^>]+(?:href="/static/)([^"?]+)[^>]*>', lambda m: '<style>'+ (ROOT/'static'/m.group(1)).read_text(encoding='utf-8')+'</style>' if m.group(1).endswith('.css') else '', html)
    scripts=''.join('<script>'+ (ROOT/'static'/name).read_text(encoding='utf-8')+'</script>' for name in ['paper_common.js','replay_paper.js','replay_trade_panel.js'])
    def load(page, storage=None, empty_products=False):
        seed=json.dumps(storage if storage is not None else ({} if empty_products else {"investDashboard.paperTrade.favoriteProducts":'["MTX"]',"investDashboard.paperTrade.selectedProduct":"MTX"}))
        mock_storage='<script>window.testStorage=new Map(Object.entries('+seed+'));Object.defineProperty(window,"localStorage",{configurable:true,value:{getItem:k=>testStorage.get(k)||null,setItem:(k,v)=>testStorage.set(k,String(v))}});</script>'
        page.set_content(html.replace('</body>',mock_storage+MOCK+scripts+'</body>'))
        if not empty_products:
            page.wait_for_function("!document.querySelector('#ptBuy').disabled")
        else:
            page.wait_for_function("document.querySelector('#ptRun').value==='7' && requests.some(r=>r.action==='sync')")
    with sync_playwright() as p:
            browser=p.chromium.launch(executable_path=os.environ.get('CHROMIUM_PATH') or shutil.which('chromium'),args=['--no-sandbox'])
            page=browser.new_page(viewport={'width':1440,'height':900});errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
            page.on('dialog',lambda d:d.accept())
            load(page, empty_products=True)
            assert page.locator('#ptBuy').is_disabled()
            assert page.locator('#ptProduct').is_disabled()
            page.locator('#ptProductManage').click()
            page.locator('#ptFavoriteMTX').check()
            assert page.locator('#ptProduct').input_value()=='MTX'
            assert page.locator('#ptProduct option').count()==1
            page.locator('#ptFavoriteTMF').check()
            page.locator('#ptProduct').select_option('TMF')
            page.locator('#ptFavoriteMTX').uncheck()
            assert page.locator('#ptProduct').input_value()=='TMF'
            assert page.locator('#ptProduct option').count()==1
            saved_products=page.evaluate('Object.fromEntries(testStorage)')
            page.close();page=browser.new_page(viewport={'width':1440,'height':900});page.on('pageerror',lambda e:errors.append(str(e)));page.on('dialog',lambda d:d.accept())
            load(page,saved_products)
            assert page.locator('#ptProduct').input_value()=='TMF'
            assert page.locator('#ptProduct option').count()==1
            page.locator('#ptProductManage').click()
            page.locator('#ptFavoriteTMF').uncheck()
            assert page.locator('#ptBuy').is_disabled()
            page.locator('#ptFavoriteMTX').check()
            page.locator('#ptProductManage').click()
            assert page.locator('#ptProduct').input_value()=='MTX'
            assert page.locator('#ptAutoPause').is_checked()
            assert page.locator('#ptAutoPause').is_checked()
            assert page.locator('#ptPanel').evaluate("e=>getComputedStyle(e).position")=='fixed'
            # Old behavior: pause + confirmation.
            page.locator('#ptBuy').click();assert page.locator('#ptConfirmDialog').is_visible();assert page.evaluate('pauses')==0;page.locator('#ptConfirmSend').click();page.wait_for_function("requests.some(r=>r.action==='order') && !document.querySelector('#ptBuy').disabled")
            assert page.evaluate("requests.filter(r=>r.action==='order').at(-1).product")=='MTX'
            assert page.evaluate('pauses')==1
            assert page.locator('#ptToastStack').inner_text().find('39,000')>=0
            # Confirmation stays non-blocking and commits at the final click.
            page.locator('#ptAutoPause').uncheck();page.evaluate('s.playing=true');page.locator('#ptBuy').click();page.evaluate('advanceTick()');assert page.evaluate('s.playing');page.locator('#ptConfirmCancel').click();assert not page.locator('#ptConfirmDialog').is_visible();page.locator('#ptConfirmOrder').uncheck();page.evaluate("s.index=1;s.tickId='1';s.now=initial;s.tickTime=initial;s.price=39000")
            # Live action can be clicked while a sync request is in flight.
            page.locator('#ptAutoPause').uncheck();page.evaluate('s.playing=true;advanceTick();deferSync=true;poll()');page.wait_for_function('typeof releaseSync === "function"')
            assert page.locator('#ptBuy').is_enabled()
            page.evaluate('advanceTick();deferOrder=true');page.locator('#ptBuy').click();assert page.locator('#ptBuy').is_disabled()
            page.evaluate('advanceTick();deferSync=false;releaseSync()');page.wait_for_function('typeof releaseOrder === "function"')
            assert page.evaluate("requests.filter(r=>r.action==='order').at(-1).tick_id")=='3'
            assert page.evaluate('s.playing && pauses===1')
            page.evaluate('advanceTick();deferOrder=false;releaseOrder()');page.wait_for_function("!document.querySelector('#ptBuy').disabled && requests.some(r=>r.action==='sync'&&r.tick_id==='5')")
            # Tabs, current positions and two-step live close-all.
            page.locator('#ptTabOpen').click();assert page.locator('#paperPositions').is_visible() and not page.locator('#paperTicket').is_visible()
            page.locator('#ptCloseAll').click();assert not page.evaluate("requests.some(r=>r.action==='close_all')")
            page.locator('#ptCloseAll').click();page.wait_for_function("requests.some(r=>r.action==='close_all')")
            assert page.evaluate('s.playing && pauses===1')
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('成交回報｜平倉')")
            # Panel drag, resize, persistence, minimize, restore, dock.
            head=page.locator('#ptDragHandle').bounding_box();before=page.locator('#ptPanel').bounding_box()
            page.mouse.move(head['x']+35,head['y']+15);page.mouse.down();page.mouse.move(430,160,steps=8);page.mouse.up()
            after=page.locator('#ptPanel').bounding_box();assert abs(after['x']-before['x'])>50
            page.locator('#ptMinimize').click();assert not page.locator('#ptPanelContent').is_visible()
            page.locator('#ptPanelShow').click();assert page.locator('#ptPanelContent').is_visible()
            assert page.locator('#ptHide').count()==0
            # Resize at both lower corners; minimized/docked views ignore the saved height.
            page.locator('#ptTabOrder').click()
            before=page.locator('#ptPanel').bounding_box();corner=page.locator('#ptResizeRight').bounding_box()
            page.mouse.move(corner['x']+9,corner['y']+8);page.mouse.down();page.mouse.move(corner['x']+109,corner['y']-42,steps=8);page.mouse.up()
            after=page.locator('#ptPanel').bounding_box();assert after['width']>before['width']+70,(before,after)
            assert after['height']>=300
            corner=page.locator('#ptResizeLeft').bounding_box();page.mouse.move(corner['x']+9,corner['y']+8);page.mouse.down();page.mouse.move(corner['x']-51,corner['y']+8,steps=8);page.mouse.up()
            wider=page.locator('#ptPanel').bounding_box();assert wider['width']>after['width']+40,(after,wider)
            page.locator('#ptMinimize').click();assert not page.locator('#ptResizeRight').is_visible();assert page.locator('#ptPanel').bounding_box()['height']<100
            page.locator('#ptPanelShow').click();assert abs(page.locator('#ptPanel').bounding_box()['height']-wider['height'])<=2

            page.locator('#ptDock').click();assert page.locator('#ptPanel').evaluate("e=>getComputedStyle(e).position")!='fixed';assert not page.locator('#ptResizeRight').is_visible();assert page.locator('#ptPanel').evaluate("e=>e.style.height")==''
            page.locator('#ptDock').click();page.locator('#ptTabOrder').click()
            # Network failure pauses for safety; no automatic duplicate order.
            page.evaluate('failOrder=true');count=page.evaluate("requests.filter(r=>r.action==='order').length");page.locator('#ptBuy').click();page.wait_for_function('pauses===2');page.wait_for_function("!document.querySelector('#ptBuy').disabled")
            assert page.evaluate("requests.filter(r=>r.action==='order').length")==count+1
            saved=page.evaluate('Object.fromEntries(testStorage)');page.close();page=browser.new_page(viewport={'width':1440,'height':900});page.on('pageerror',lambda e:errors.append(str(e)));saved['investDashboard.paperTrade.panel.visible']='false';load(page,saved);assert not page.locator('#ptAutoPause').is_checked();assert page.locator('#ptPanel').is_visible();assert abs(page.locator('#ptPanel').bounding_box()['width']-wider['width'])<=2
            page.set_viewport_size({'width':390,'height':650});page.wait_for_timeout(150);rect=page.locator('#ptPanel').bounding_box();assert rect['x']>=0 and rect['x']+rect['width']<=391 and rect['y']>=0 and rect['y']+rect['height']<=651,rect
            # Real snapshots can contain a resting order, later fill, and automatic exit.
            page.close();page=browser.new_page(viewport={'width':1440,'height':900});page.on('pageerror',lambda e:errors.append(str(e)));load(page)
            page.locator('#ptAutoPause').uncheck();page.locator('#ptBuy').click();page.evaluate('advanceTick()');page.locator('#ptConfirmSend').click()
            page.wait_for_function("requests.some(r=>r.action==='order') && !document.querySelector('#ptBuy').disabled")
            assert page.evaluate("requests.filter(r=>r.action==='order').at(-1).tick_id")=='2'
            assert page.evaluate('pauses')==0
            page.evaluate("orders.push({id:99,product:'MTX',direction:'SHORT',quantity:2,order_type:'LIMIT',target:39050,status:'PENDING'});advanceTick();poll()")
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('委託已受理')")
            page.evaluate("orders[orders.length-1]={...orders.at(-1),status:'FILLED'};trades.push({id:99,order_id:99,run_id:7,product:'MTX',direction:'SHORT',quantity:2,entry_time:'2026-11-10T08:45:03',entry_price:39050,actual:{net:0}});advanceTick();poll()")
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('39,050')")
            page.evaluate("trades[trades.length-1]={...trades.at(-1),exit_time:'2026-11-10T08:45:04',exit_price:39060,exit_reason:'STOP_LOSS',actual:{net:-1000},comparison:{TX:{net:-4000},MTX:{net:-1000},TMF:{net:-200}}};advanceTick();poll()")
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('成交回報｜停損')")
            count=page.locator('#ptToastStack .pt-toast').count();page.evaluate('advanceTick();poll()');page.wait_for_timeout(250);assert page.locator('#ptToastStack .pt-toast').count()==count
            # Move the report stack, then ensure subsequent reports use the saved anchor.
            handle=page.locator('#ptToastStack .pt-toast-drag').last.bounding_box();before=page.locator('#ptToastStack').bounding_box()
            page.mouse.move(handle['x']+25,handle['y']+8);page.mouse.down();page.mouse.move(handle['x']-300,handle['y']-100,steps=6);page.mouse.up()
            after=page.locator('#ptToastStack').bounding_box();assert after['x']<before['x']-200,(before,after)
            assert page.evaluate("!!testStorage.get('investDashboard.paperTrade.toastPosition')")
            # Manual single close returns a closed trade, not a deleted trade.
            page.locator('#ptConfirmOrder').uncheck();page.locator('#ptTabOpen').click();page.locator('#ptOpen button').first.click()
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('成交回報｜平倉')")
            assert abs(page.locator('#ptToastStack').bounding_box()['x']-after['x'])<=2
            # Simulate an opposite order that closes a previously open slice: no generic duplicate.
            page.evaluate("orders.push({id:101,product:'MTX',direction:'SHORT',quantity:1,order_type:'MARKET',status:'FILLED'});trades.push({id:101,order_id:1,exit_order_id:101,run_id:7,product:'MTX',direction:'LONG',quantity:1,entry_time:'2026-11-10T08:45:00',entry_price:39000,exit_time:'2026-11-10T08:45:06',exit_price:39006,exit_reason:'MANUAL',actual:{net:300},comparison:{TX:{net:1200},MTX:{net:300},TMF:{net:60}}});advanceTick();poll()")
            page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('交易 #101')")
            assert '委託 #101' not in page.locator('#ptToastStack').inner_text()
            saved=page.evaluate('Object.fromEntries(testStorage)');page.close();page=browser.new_page(viewport={'width':1440,'height':900});page.on('pageerror',lambda e:errors.append(str(e)));load(page,saved)
            page.locator('#ptTabOrder').click();page.locator('#ptConfirmOrder').uncheck();page.locator('#ptBuy').click();page.wait_for_function("document.querySelector('#ptToastStack').textContent.includes('成交回報')")
            assert abs(page.locator('#ptToastStack').bounding_box()['x']-after['x'])<=2
            page.locator('#ptToastReset').click();assert not page.evaluate("testStorage.get('investDashboard.paperTrade.toastPosition')")
            assert page.locator('#ptToastStack').bounding_box()['x']>before['x']-2
            page.wait_for_timeout(6200);assert page.locator('#ptToastStack .pt-toast').count()==0
            assert not errors,errors
            browser.close();print('Replay trading panel: live tick capture, sync ordering, pause, tabs, drag, dock, persistence, failure recovery passed.')
if __name__=='__main__': main()
