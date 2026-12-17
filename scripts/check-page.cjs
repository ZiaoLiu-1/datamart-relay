// Use an isolated browser profile for the public page. No logged-in browser data.
const {chromium} = require('playwright-core');
const assert = require('node:assert/strict');
const url = 'https://ziaoliu.io/pages/datamart-relay/';
const down = process.argv.includes('--offline');
(async()=>{
 const browser=await chromium.launch({channel:'chrome',headless:true});
 try{
 const reports=await Promise.all([1440,390].map(async width=>{
  const page=await browser.newPage({viewport:{width,height:width===390?844:950}});
  const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  page.on('console',m=>{if(m.type()==='error')errors.push(m.text())});
  // Simulate an unavailable API in this tab only. No service interruption.
  if (down) await page.route('**/api/**',route=>route.fulfill({status:200,contentType:'application/json',body:'{"unavailable":true}'}));
  await page.goto(url,{waitUntil:'domcontentloaded'});
  await page.locator('#player').waitFor();
  await page.locator(down?'#unavailable':'#health[data-state=ok]').waitFor({timeout:25000});
  await page.evaluate(()=>document.fonts.ready);
  const headline=await page.locator('h1').innerText();
  const subtitle=await page.locator('.hero p').innerText();
  const source=await page.locator('nav a[href^="https://github.com/"]').getAttribute('href');
  const footer=await page.locator('footer').innerText();
  assert.match(headline,/Datamart\s+Relay/);
  assert.equal(subtitle,'A learning project on Confluent Cloud and Apache Kafka — by Ziao Liu');
  assert.equal(source,'https://github.com/ZiaoLiu-1/datamart-relay');
  for(const statement of ['Environment and Climate Change Canada','unaffiliated with ECCC, Confluent and IBM','not an official warning service','AI assisted'])assert.ok(footer.includes(statement));
  if (!down) await page.waitForFunction(()=>document.querySelector('#hop-details').innerText.includes('UTC'));
  const deployment=await page.locator('#hop-details').innerText();
  if (!down){
   for (const label of ['Since deployment','UTC','Quarantined','Requeued','Redeliveries','Reconnects'])assert.ok(deployment.toLowerCase().includes(label.toLowerCase()));
   assert.equal(await page.locator('#topic-grid table').count(),5);
  }
  const read=async()=>page.locator('#feed-info').innerText();
  const initial=await read();
  const label=(down?'offline':'live')+'-'+width;
  await page.screenshot({path:'.local/'+label+'.png'});
  const layout=await page.evaluate(()=>({width:document.documentElement.scrollWidth,title:document.title,stages:document.querySelectorAll('.hop').length,health:document.getElementById('health').textContent}));
  if(down){
   await page.locator('#watch').click();
   await page.waitForFunction(()=>document.querySelector('#mode').innerText==='Pause');
  }else{
   await page.locator('#route button').nth(2).click();
   await page.waitForTimeout(450);
   await page.locator('#live').screenshot({path:'.local/flow-'+width+'.png'});
   await page.waitForFunction(before=>document.querySelector('#feed-info').innerText!==before && /[1-9]\d* via SSE/.test(document.querySelector('#feed-info').innerText),initial,{timeout:65000});
   await page.waitForTimeout(2400);
  }
  const result={width,headline,subtitle,source,footer,deployment,layout,errors,initial,after:await read(),lab:await page.locator('#mode').innerText(),unavailable:await page.locator('#unavailable').isVisible()};
  await page.close();
  return result;
 }));
 console.log(JSON.stringify(reports,null,2));
 for (const r of reports){assert.equal(r.layout.width,r.width);assert.equal(r.layout.stages,7);assert.equal(r.unavailable,down);assert.deepEqual(r.errors,[])}
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
