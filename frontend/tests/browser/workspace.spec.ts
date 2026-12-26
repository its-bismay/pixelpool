import { test, expect } from '@playwright/test'
import type { Page } from '@playwright/test'

const id = '11111111-1111-4111-8111-111111111111'
const png = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jM1sAAAAASUVORK5CYII=', 'base64')
const preview='data:image/png;base64,'+png.toString('base64')
const base = {batch_id:id,total:1,done:0,failed:0,cancelled:0,queued:0,processing:1,uploading:0,workers:4,processing_ms:40,created_at:new Date().toISOString(),processing_started_at:new Date().toISOString(),processed:0,progress_percent:0,terminal:false,status:'processing'}
const completed = {...base,done:1,processed:1,processing:0,progress_percent:100,terminal:true,status:'done'}
const cancelled = {...base,cancelled:1,processing:0,terminal:true,status:'cancelled'}
const output = {id:'output',width:320,size_bytes:png.length,filename:'sample-320.jpg',preview_url:preview,download_url:'http://localhost:8080/test-download',expires_at:new Date(Date.now()+600000).toISOString()}
const result = (state:typeof base)=>({...state,images:[{id:'image',original_name:'sample.png',status:state.status,error:null,created_at:state.created_at,outputs:state.status==='done'?[output]:[]}]})
const headers={'access-control-allow-origin':'http://localhost:5173','access-control-allow-methods':'GET, POST, OPTIONS','access-control-allow-headers':'content-type'}
async function mockBatch(page: Page, finish: 'done'|'cancelled') {
  let current=base
  await page.route('**/api/batches**',async route=>{
    const url=new URL(route.request().url())
    if(route.request().method()==='OPTIONS'){await route.fulfill({status:204,headers});return}
    if(url.pathname==='/api/batches'&&route.request().method()==='POST'){
      await route.fulfill({status:201,headers,json:{batch_id:id,status:'queued',total:1}});return
    }
    await route.continue()
  })
  await page.route('**/api/batches/'+id,route=>route.fulfill({headers,json:result(current)}))
  await page.route('**/api/batches/'+id+'/events',async route=>{
    if(finish==='done')current=completed
    await route.fulfill({headers:{...headers,'content-type':'text/event-stream'},body:'event: progress\ndata: '+JSON.stringify(current)+'\n\n'})
  })
  await page.route('**/api/batches/'+id+'/cancel',route=>{current=cancelled;return route.fulfill({headers,json:current})})
  await page.route('**/test-download',route=>route.fulfill({body:png,headers:{'content-type':'image/jpeg','content-disposition':'attachment; filename="sample-320.jpg"'}}))
}
test('home, file validation, upload, results and download',async({page})=>{
  await mockBatch(page,'done')
  await page.goto('/')
  await expect(page.getByRole('heading',{name:'Resize more. Wait less.'})).toBeVisible()
  await page.getByRole('link',{name:'Start processing'}).click()
  await expect(page.getByRole('heading',{name:'New batch'})).toBeVisible()
  await page.getByLabel('Choose image files').setInputFiles({name:'invalid.txt',mimeType:'text/plain',buffer:Buffer.from('not an image')})
  await expect(page.getByText('Only JPEG and PNG files are supported.',{exact:false})).toBeVisible()
  await page.getByLabel('Choose image files').setInputFiles({name:'sample.png',mimeType:'image/png',buffer:png})
  await expect(page.getByText('sample.png',{exact:true})).toBeVisible()
  await page.getByRole('button',{name:'Process 1 image',exact:true}).click()
  await expect(page).toHaveURL(new RegExp(id))
  await expect(page.getByText('All images processed. Your results are ready.')).toBeVisible()
  await expect(page.getByRole('button',{name:'320px',exact:true})).toBeVisible()
  const download=page.waitForEvent('download')
  await page.getByRole('button',{name:'Download',exact:true}).click()
  expect((await download).suggestedFilename()).toBe('sample-320.jpg')
  await page.reload()
  await expect(page.getByText('All images processed. Your results are ready.')).toBeVisible()
})
test('cancel a running batch and display terminal state',async({page})=>{
  await mockBatch(page,'cancelled')
  await page.goto('/#/workspace/'+id)
  await expect(page.getByRole('button',{name:'Cancel batch'})).toBeVisible()
  await page.getByRole('button',{name:'Cancel batch'}).click()
  await expect(page.getByText('Batch finished',{exact:true})).toBeVisible()
  await expect(page.getByRole('button',{name:'Cancel batch'})).toHaveCount(0)
})
test('mobile landing and workspace have no horizontal overflow',async({page})=>{
  await page.setViewportSize({width:390,height:844})
  await page.goto('/')
  await expect(page.getByRole('link',{name:'Start processing'})).toBeVisible()
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true)
  await page.getByRole('link',{name:'Start processing'}).click()
  await expect(page.getByRole('button',{name:'Browse files'})).toBeVisible()
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true)
})
