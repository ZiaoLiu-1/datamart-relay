const {chromium} = require('playwright-core');
const assert = require('node:assert/strict');
const url='https://ziaoliu.io/pages/datamart-relay/';
(async()=>{
 const browser=await chromium.launch({channel:'chrome',headless:true});
 const report=[];
 try{
  for (const width of [390,1440]){
   const page=await browser.newPage({viewport:{width,height:900}});
   const errors=[];
   page.on('pageerror',e=>errors.push(e.message));
   page.on('console',m=>{if(m.type()==='error')errors.push(m.text())});
   await page.goto(url,{waitUntil:'domcontentloaded'});
   await page.locator('#health[data-state=ok]').waitFor({timeout:25000});
   const stages=[];
   for(let i=0;i<7;i++){
    const item=page.locator('#route button').nth(i);
    await item.click();
    stages.push(await page.locator('#hop-title').innerText());
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth),width);
   }
   for (const name of ['partitions','runtime']){
    await page.locator('#'+name+' summary').click();
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth),width);
   }
   await page.locator('#replay-view').click();
   await page.locator('#ten-min').click();
   await page.locator('#replay-start').click();
   await page.waitForFunction(()=>document.querySelector('#replay-note').innerText.includes('Replay complete'),null,{timeout:30000});
   const playback=await page.locator('#replay-note').innerText();
   await page.locator('#now-view').click();
   await page.locator('#freeze').click();
   const paused=await page.locator('#feed-state').innerText();
   await page.locator('#freeze').click();
   await page.locator('#watch').click();
   await page.waitForFunction(()=>document.querySelector('#mode').innerText==='Pause');
   await page.locator('#toggle').click();
   await page.locator('#next').click();
   const lab=await page.locator('#story-title').innerText();
   const keys=await page.evaluate(async()=>{const r=await (await fetch('./api/alerts/active')).json();return Array.from(new Set(r.flatMap(t=>Object.keys(t)))).sort()});
   const forbidden=keys.filter(k=>!['identifier','sender','msgType','sent','expires','references','url'].includes(k));
   assert.deepEqual(forbidden,[]);
   report.push({width,errors,stages,playback,paused,lab,keys});
   await page.close();
  }
  console.log(JSON.stringify(report,null,2));
  for(const result of report){assert.deepEqual(result.errors,[]);assert.equal(new Set(result.stages).size,7)}
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
