import { test } from 'node:test'
import assert from 'node:assert/strict'
import { fileError, validateFile, inspectDimensions, formatBytes, formatDuration, isBatchId, MAX_BYTES } from '../src/api/files.ts'

function png(w,h) {
  const bytes = new Uint8Array(33)
  const v = new DataView(bytes.buffer)
  for (const [offset,value] of [[0,0x89504e47],[4,0x0d0a1a0a],[8,13],[12,0x49484452],[16,w],[20,h]]) v.setUint32(offset,value)
  return bytes
}
function jpeg(w,h) {
  return Uint8Array.from([0xff,0xd8,0xff,0xc0,0,8,8,h>>8,h&255,w>>8,w&255,1])
}
test('accepts supported input MIME types and extensions when MIME is missing',()=>{
  for(const [name,type] of [['a.png','image/png'],['a.jpg','image/jpeg'],['a.JPEG','']]) assert.equal(fileError({name,type,size:10}),null)
})
test('rejects unsupported, empty and oversized files',()=>{
  assert.match(fileError({name:'a.gif',type:'image/gif',size:100}),/JPEG and PNG/)
  assert.match(fileError({name:'a.png',type:'image/png',size:0}),/empty/)
  assert.match(fileError({name:'a.png',type:'image/png',size:MAX_BYTES+1}),/10 MB/)
  assert.equal(fileError({name:'a.png',type:'image/png',size:MAX_BYTES}),null)
})
test('PNG dimensions and megapixel boundary',async()=>{
  assert.deepEqual(inspectDimensions(new DataView(png(800,400).buffer)),{width:800,height:400})
  assert.equal(await validateFile(new File([png(8000,5000)],'image.png',{type:'image/png'})),null)
  assert.match(await validateFile(new File([png(8001,5000)],'image.png',{type:'image/png'})),/40 megapixels/)
})
test('JPEG dimensions and corrupted header handling',async()=>{
  assert.deepEqual(inspectDimensions(new DataView(jpeg(640,480).buffer)),{width:640,height:480})
  assert.equal(await validateFile(new File([jpeg(640,480)],'image.jpg',{type:'image/jpeg'})),null)
  assert.match(await validateFile(new File(['garbage'],'image.jpg',{type:'image/jpeg'})),/corrupted/)
  assert.equal(inspectDimensions(new DataView(Uint8Array.of(0xff,0xd8,0xff,0xc0).buffer)),null)
})
test('formatting and UUID validation',()=>{
  assert.equal(formatBytes(1024),'1.0 KB')
  assert.equal(formatBytes(1024*1024),'1.0 MB')
  assert.equal(formatDuration(2500),'2.5 s')
  assert.equal(isBatchId('11111111-1111-4111-8111-111111111111'),true)
  assert.equal(isBatchId('../other'),false)
})
