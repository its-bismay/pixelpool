import { test } from 'node:test'
import assert from 'node:assert/strict'
import { getBatch, cancelBatch, uploadBatch, openEvents } from '../src/api/batches.ts'
const id='11111111-1111-4111-8111-111111111111'
test('results and cancellation use correct API paths and report errors',async()=>{
  const original=globalThis.fetch
  const calls=[]
  try{
    globalThis.fetch=async (url,init)=>{calls.push([url,init]);return new Response(JSON.stringify({batch_id:id,status:'done'}),{status:200})}
    assert.equal((await getBatch(id)).batch_id,id)
    await cancelBatch(id)
    assert.match(calls[0][0],new RegExp('/api/batches/'+id+'$'))
    assert.equal(calls[0][1].cache,'no-store')
    assert.match(calls[1][0],/\/cancel$/)
    assert.equal(calls[1][1].method,'POST')
    globalThis.fetch=async()=>new Response(JSON.stringify({error:'batch not found'}),{status:404})
    await assert.rejects(getBatch(id),/batch not found/)
  }finally{globalThis.fetch=original}
})
test('XHR upload builds multipart form and reports progress',async()=>{
  const Original=globalThis.XMLHttpRequest
  try{
    globalThis.XMLHttpRequest=class{
      upload={}
      open(method,url){assert.equal(method,'POST');assert.match(url,/\/api\/batches$/)}
      send(form){
        assert.equal(form.getAll('files').length,2)
        this.upload.onprogress({lengthComputable:true,loaded:50,total:100})
        this.status=201;this.responseText=JSON.stringify({batch_id:id,status:'queued',total:2})
        this.onload()
      }
    }
    const progress=[]
    const result=await uploadBatch([new File(['x'],'a.png'),new File(['y'],'b.png')],n=>progress.push(n),new AbortController().signal)
    assert.deepEqual(progress,[50]);assert.equal(result.batch_id,id)
  }finally{globalThis.XMLHttpRequest=Original}
})
test('XHR upload cancellation rejects with AbortError',async()=>{
  const Original=globalThis.XMLHttpRequest
  try{
    globalThis.XMLHttpRequest=class{upload={};open(){};send(){};abort(){this.onabort()}}
    const controller=new AbortController()
    const result=uploadBatch([new File(['x'],'a.png')],()=>{},controller.signal)
    controller.abort()
    await assert.rejects(result,{name:'AbortError'})
  }finally{globalThis.XMLHttpRequest=Original}
})
test('SSE targets batch events endpoint',()=>{
  const Original=globalThis.EventSource
  try{
    globalThis.EventSource=class{constructor(url){this.url=url}}
    assert.match(openEvents(id).url,new RegExp('/api/batches/'+id+'/events$'))
  }finally{globalThis.EventSource=Original}
})
