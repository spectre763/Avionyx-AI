"""Browser UI smoke test using inline real source and a worker adapter, for sandboxes that block HTTP and workers.
Run after pip install playwright; set CHROMIUM if needed. Screenshots optional.
"""
import os, json, re
from pathlib import Path
from playwright.sync_api import sync_playwright
root=Path(__file__).resolve().parents[1]; public=root/'public'
engine=(public/'engine.mjs').read_text(); engine=re.sub(r'\bexport\s+','',engine)
worker=(public/'worker.mjs').read_text().split('\n',1)[1]
assistant=(public/'assistant.mjs').read_text(); assistant=re.sub(r'\bexport\s+','',assistant)
app=(public/'app.mjs').read_text().split('\n',1)[1]
app=app.replace("new Worker(new URL('./worker.mjs',import.meta.url),{type:'module'})","new WorkerAdapter()")
adapter="""const WorkerAdapter=(()=>{"""+engine+""";return class {terminate(){this.stopped=true;} async postMessage(d){try{let result=await analyze(d.file,{limit:d.limit,onProgress:(fraction,rows)=>{if(!this.stopped)this.onmessage({data:{type:'progress',fraction,rows}});}});if(!this.stopped)this.onmessage({data:{type:'done',result}});}catch(e){if(!this.stopped)this.onmessage({data:{type:'error',message:e.message}});}}};})();"""

# Keep engine and app in separate scopes; the test adapter runs the actual engine.
html=(public/'index.html').read_text().replace('<link rel="stylesheet" href="style.css">','<style>'+ (public/'style.css').read_text()+'</style>')
html=html.replace('<script type="module" src="app.mjs"></script>','<script type="module">'+assistant+'\n'+app+'</script>')
# assistant defines f; isolate local helper namespace to avoid collision with app's f.
html=html.replace(assistant+'\n'+app,'const {answer,routeQuestion,tools}=(()=>{'+assistant+'\nreturn {answer,routeQuestion,tools};})();\n'+adapter+'\n'+app)
with sync_playwright() as p:
    browser=p.chromium.launch(executable_path=os.environ.get('CHROMIUM','/usr/bin/chromium'),headless=True,args=['--no-sandbox'])
    page=browser.new_page(viewport={'width':1440,'height':1000}); errors=[];page.on('pageerror',lambda e: errors.append(str(e)))
    page.set_content(html);page.wait_for_selector('#home');page.wait_for_timeout(100)
    out=os.environ.get('SCREENSHOTS')
    if out: page.screenshot(path=str(Path(out)/'Avionyx-homepage.png'),full_page=True)
    assert page.locator('#workspace').is_hidden();assert page.locator('#process').is_disabled()
    page.locator('#file').set_input_files(str(root/'tests/fixtures/flights.csv'));page.locator('#process').click();page.wait_for_selector('#workspace',timeout=5000);assert page.locator('.kpi strong').first.inner_text()=='7'
    if out: page.screenshot(path=str(Path(out)/'Avionyx-dashboard.png'),full_page=True)
    for name in ['airlines','delays','quality','pipeline','prediction','assistant','reports']:
        page.locator(f'[data-page={name}]').click();assert page.locator('.panel').count()>0
    page.locator('[data-page=assistant]').click();page.locator('#question').fill('show quality');page.locator('#ask button').click();page.wait_for_function("document.querySelector('.answer').textContent.includes('Acceptance')")
    page.locator('[data-page=reports]').click()
    with page.expect_download() as dl:page.locator('[data-export=airlines]').click()
    assert dl.value.suggested_filename=='avionyx-airlines.csv'
    page.locator('#reset').click();assert page.locator('#workspace').is_hidden();assert page.locator('#process').is_disabled();assert not errors,errors
    mobile=browser.new_page(viewport={'width':390,'height':844},device_scale_factor=1);mobile.set_content(html)
    if out:mobile.screenshot(path=str(Path(out)/'Avionyx-mobile.png'),full_page=True)
    assert mobile.evaluate('document.documentElement.scrollWidth')==390
    browser.close();print('PASS: empty state, real engine via inline worker adapter, upload, navigation, assistant, export, reset, mobile layout (inline harness)')
