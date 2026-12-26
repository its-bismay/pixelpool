import { useCallback, useEffect, useRef, useState } from 'react'
import { WarningCircle as AlertCircle, ArrowLeft, Check, XCircle as CircleX, DownloadSimple as Download, FileImage, ImageSquare as ImagePlus, Images, SpinnerGap as LoaderCircle, Plus, ArrowsClockwise as RefreshCw, CloudArrowUp as UploadCloud, X, Lightning as Zap } from '@phosphor-icons/react'
import { Button, buttonVariants } from '@/components/ui/button'
import { cancelBatch, getBatch, openEvents, uploadBatch } from '@/api/batches'
import type { BatchProgress, BatchResult, ImageResult, Output } from '@/api/batches'
import { formatBytes, formatDuration, MAX_FILES, validateFile } from '@/api/files'

type Selected = { id: string; file: File; url: string }
const errorMessage = (err: unknown) => err instanceof Error ? err.message : 'Something went wrong.'
const isAbort = (err: unknown) => err instanceof DOMException && err.name === 'AbortError'

function Status({ status }: { status: string }) {
  return <span className={'status-pill status-'+status}><span/>{status === 'done' ? 'Complete' : status[0].toUpperCase()+status.slice(1)}</span>
}

function ResultCard({ image, download }: { image: ImageResult; download: (output: Output) => void }) {
  const [width, setWidth] = useState<number | null>(null)
  const selected = image.outputs.find(o => o.width === width) || image.outputs[0]
  const [broken, setBroken] = useState('')
  return <article className="result-card">
    <div className="result-image">
      {selected && broken !== selected.preview_url ? <img alt={image.original_name} src={selected.preview_url} onError={() => setBroken(selected.preview_url)}/> : <div className="result-placeholder">{image.status === 'failed' ? <AlertCircle size={30}/> : <FileImage size={30}/>}<span>{selected ? 'Preview unavailable' : image.status === 'failed' ? 'Processing failed' : image.status === 'cancelled' ? 'Cancelled' : 'Waiting for output'}</span></div>}
      <div className="result-state"><Status status={image.status}/></div>
    </div>
    <div className="result-info">
      <h3 title={image.original_name}>{image.original_name}</h3>
      {image.error && <p className="image-error" role="alert">{image.error}</p>}
      {selected && <><div className="size-choices" aria-label="Output size">{image.outputs.map(o => <button key={o.id} type="button" aria-pressed={selected.id===o.id} className={selected.id===o.id?'selected':''} onClick={()=>setWidth(o.width)}>{o.width}px</button>)}</div><div className="result-download"><span>JPEG · {formatBytes(selected.size_bytes)}</span><Button size="sm" variant="outline" onClick={()=>download(selected)}><Download size={15}/> Download</Button></div></>}
    </div>
  </article>
}

export function Workspace({ batchId }: { batchId: string | null }) {
  const [files, setFiles] = useState<Selected[]>([])
  const filesRef = useRef<Selected[]>([])
  const input = useRef<HTMLInputElement>(null)
  const validationLock = useRef(false)
  const mounted = useRef(true)
  const uploadController = useRef<AbortController | null>(null)
  const [validating, setValidating] = useState(false)
  const [dragging, setDragging] = useState(false)
  const [uploading, setUploading] = useState(false)
  const [uploadPercent, setUploadPercent] = useState(0)
  const [errors, setErrors] = useState<string[]>([])
  const [state, setState] = useState<BatchProgress | null>(null)
  const [result, setResult] = useState<BatchResult | null>(null)
  const [connection, setConnection] = useState<'connecting'|'live'|'reconnecting'|'complete'>('connecting')
  const [refreshing, setRefreshing] = useState(false)
  const [cancelling, setCancelling] = useState(false)
  const [requestError, setRequestError] = useState('')
  const [filter, setFilter] = useState<'all'|'done'|'failed'|'cancelled'>('all')
  const [retry, setRetry] = useState(0)

  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false; uploadController.current?.abort(); filesRef.current.forEach(f=>URL.revokeObjectURL(f.url)); filesRef.current=[] }
  }, [])

  const addFiles = async (incoming: File[]) => {
    if (validationLock.current || uploading || batchId) return
    validationLock.current = true
    setValidating(true)
    setErrors([])
    const errors: string[] = []
    const additions: Selected[] = []
    try {
      for (const file of incoming) {
        if (!mounted.current) break
        if (filesRef.current.length + additions.length >= MAX_FILES) { errors.push('A batch can contain at most 100 images. Remaining files were skipped.'); break }
        if ([...filesRef.current,...additions].some(f=>f.file.name===file.name && f.file.size===file.size && f.file.lastModified===file.lastModified)) { errors.push(file.name+': already added.'); continue }
        let issue: string | null
        try { issue = await validateFile(file) } catch { issue = 'Could not read file.' }
        if (!mounted.current) break
        if (issue) { errors.push(file.name+': '+issue); continue }
        additions.push({id:crypto.randomUUID(),file,url:URL.createObjectURL(file)})
      }
      if (!mounted.current) {additions.forEach(f=>URL.revokeObjectURL(f.url));return}
      filesRef.current=[...filesRef.current,...additions]
      setFiles(filesRef.current)
      setErrors(errors)
    } finally { validationLock.current = false; if (mounted.current) setValidating(false) }
  }
  const remove = (id: string) => {
    const selected = filesRef.current.find(f=>f.id===id)
    if (selected) URL.revokeObjectURL(selected.url)
    filesRef.current=filesRef.current.filter(f=>f.id!==id);setFiles(filesRef.current)
  }
  const clear = () => {filesRef.current.forEach(f=>URL.revokeObjectURL(f.url)); filesRef.current=[];setFiles([]);setErrors([])}

  const submit = async () => {
    if (!files.length || validating || uploadController.current) return
    const controller = new AbortController()
    uploadController.current=controller
    setUploading(true);setUploadPercent(0);setErrors([])
    try {
      const response = await uploadBatch(files.map(f=>f.file),setUploadPercent,controller.signal)
      if (!mounted.current) return
      clear()
      window.location.hash = '/workspace/'+response.batch_id
    } catch(err) { if (mounted.current && !isAbort(err)) setErrors([errorMessage(err)]) }
    finally { uploadController.current=null; if(mounted.current)setUploading(false) }
  }

  useEffect(() => {
    if (!batchId) return
    const controller = new AbortController()
    let source: EventSource | null = null
    let timer: ReturnType<typeof setInterval> | undefined
    let fetching = false
    let terminal = false
    let newestProgress: BatchProgress | null = null
    let requestedResult = false
    const stateKey = (p: BatchProgress) => [p.status,p.queued,p.processing,p.done,p.failed,p.cancelled,p.uploading].join(':')
    let lastResultKey = ''
    const stop = () => { source?.close();clearInterval(timer);timer=undefined }
    const acceptProgress = (p: BatchProgress) => {
      if (p.batch_id!==batchId || controller.signal.aborted || terminal) return
      newestProgress=p;setState(p)
      if (p.terminal) {terminal=true;setConnection('complete');stop()}
    }
    const load = async () => {
      if (fetching) {requestedResult=true;return}
      fetching=true
      try {
        const data=await getBatch(batchId,controller.signal)
        if(controller.signal.aborted)return
        // An earlier GET can finish after a newer SSE event. Never regress
        // terminal state or overwrite newer counters with an older snapshot.
        if(!newestProgress || data.terminal || data.processed>=newestProgress.processed && data.processing_ms>=newestProgress.processing_ms) acceptProgress(data)
        setResult(data);lastResultKey=stateKey(data)
        setRequestError('')
        if(data.terminal){terminal=true;setConnection('complete');stop()}
        else if(newestProgress?.terminal) setRequestError("Results are not yet available. Refresh links to try again.")
      }catch(err){if(!controller.signal.aborted){setRequestError(errorMessage(err));setConnection(terminal?'complete':'reconnecting')}}
      finally{fetching=false;if(requestedResult&&!controller.signal.aborted){requestedResult=false;void load()}}
    }
    const fallback = () => {
      if(terminal || controller.signal.aborted)return
      setConnection('reconnecting')
      if(!timer)timer=setInterval(()=>void load(),3000)
      void load()
    }
    void load()
    try {
      source=openEvents(batchId)
      source.onopen=()=>{if(!terminal){setConnection('live');clearInterval(timer);timer=undefined}}
      source.onerror=fallback
      source.addEventListener('unavailable',fallback)
      source.addEventListener('progress',event=>{
        if(controller.signal.aborted||terminal)return
        try {
          const p=JSON.parse(event.data) as BatchProgress
          if(p.batch_id!==batchId)return
          setConnection('live');setRequestError('');clearInterval(timer);timer=undefined
          acceptProgress(p)
          if(p.terminal || stateKey(p)!==lastResultKey) void load()
        } catch { fallback() }
      })
    } catch {fallback()}
    return()=>{controller.abort();stop()}
  },[batchId,retry])

  const refresh = useCallback(async () => {
    if(!batchId)return null
    setRefreshing(true)
    try {
      const data=await getBatch(batchId)
      if(!mounted.current)return null
      setResult(data);setRequestError('')
      if(data.terminal)setConnection('complete')
      setState(previous=>previous&&!data.terminal && (previous.terminal||previous.processed>data.processed||previous.processing_ms>data.processing_ms)?previous:data)
      return data
    }catch(err){if(mounted.current)setRequestError(errorMessage(err));return null}
    finally{if(mounted.current)setRefreshing(false)}
  },[batchId])

  const download = async (output: Output) => {
    let link = output.download_url
    if(Date.parse(output.expires_at)-Date.now()<15_000){
      const data=await refresh()
      const updated=data?.images.flatMap(i=>i.outputs).find(o=>o.id===output.id)
      if(!updated)return
      link=updated.download_url
    }
    const a=document.createElement('a');a.href=link;a.rel='noopener noreferrer';a.download=output.filename;document.body.append(a);a.click();a.remove()
  }
  const cancel = async () => {
    if(!batchId||cancelling)return
    setCancelling(true)
    try{await cancelBatch(batchId);await refresh()}
    catch(err){if(mounted.current){setRequestError(errorMessage(err));await refresh()}}
    finally{if(mounted.current)setCancelling(false)}
  }
  const totalSize=files.reduce((sum,f)=>sum+f.file.size,0)
  const shown=result?.images.filter(i=>filter==='all'||i.status===filter)??[]

  return <main className="workspace page-shell">
    <a className="back-link" href="#/"><ArrowLeft size={16}/> Back to home</a>
    <div className="workspace-heading"><div><h1>{batchId?'Batch workspace':'New batch'}</h1><p>{batchId?'Track processing and download your optimized images.':'Add your images to resize and compress them in one go.'}</p></div>{batchId&&<a href="#/workspace" data-slot="button" className={buttonVariants({variant:"outline"})}><Plus size={17}/> New batch</a>}</div>
    {!batchId ? <>
      <div className="upload-layout">
        <div className="upload-panel">
          <div className={'drop-zone '+(dragging?'dragging':'')+(uploading?' disabled':'')} onDragOver={e=>{e.preventDefault();if(!uploading&&!validating)setDragging(true)}} onDragLeave={e=>{if(!e.currentTarget.contains(e.relatedTarget as Node))setDragging(false)}} onDrop={e=>{e.preventDefault();setDragging(false);void addFiles(Array.from(e.dataTransfer.files))}}>
            <div className="drop-icon"><UploadCloud size={30}/></div><h2>Drag and drop your images</h2><p>JPEG or PNG · 10 MB per file · Up to 100 files</p>
            <Button variant="outline" disabled={uploading||validating} onClick={()=>input.current?.click()}>{validating?<LoaderCircle className="spin" size={17}/>:<ImagePlus size={17}/>} {validating?'Checking files…':'Browse files'}</Button>
            <input ref={input} type="file" accept="image/jpeg,image/png,.jpg,.jpeg,.png" multiple className="sr-only" aria-label="Choose image files" disabled={uploading||validating} onChange={e=>{void addFiles(Array.from(e.target.files??[]));e.target.value=''}}/>
          </div>
          <div className="selection-header"><h3>Selected images <span>{files.length}/{MAX_FILES}</span></h3>{files.length>0&&<button className="subtle-button" disabled={uploading||validating} onClick={clear}>Clear all</button>}</div>
          {files.length ? <div className="file-list">{files.map(f=><div className="file-row" key={f.id}><img src={f.url} alt=""/><div><strong title={f.file.name}>{f.file.name}</strong><small>{formatBytes(f.file.size)}</small></div><button className="icon-button" aria-label={'Remove '+f.file.name} disabled={uploading||validating} onClick={()=>remove(f.id)}><X size={17}/></button></div>)}</div> : <div className="empty-selection"><Images size={23}/><span>No images added yet.</span></div>}
          {errors.length>0&&<div className="error-box" role="alert"><AlertCircle size={18}/><div><strong>Check your files</strong><ul>{errors.map((err,i)=><li key={i}>{err}</li>)}</ul></div><button aria-label="Dismiss errors" onClick={()=>setErrors([])}><X size={16}/></button></div>}
        </div>
        <aside className="settings-panel"><h2>Output settings</h2><p>Every image is optimized with these settings.</p><div className="setting-row"><span>Format</span><strong>JPEG</strong></div><div className="setting-row"><span>Quality</span><strong>80%</strong></div><div className="setting-row sizes-row"><span>Widths</span><div>{[1280,640,320].map(w=><span key={w}>{w}px</span>)}</div></div><div className="setting-row"><span>Upscaling</span><strong>Disabled</strong></div><div className="setting-row"><span>Transparency</span><strong>White background</strong></div><div className="summary-box"><div><span>Input files</span><strong>{files.length}</strong></div><div><span>Total input size</span><strong>{formatBytes(totalSize)}</strong></div></div>
          {uploading?<><div className="progress-label"><span>{uploadPercent===100?'Waiting for server…':'Uploading images…'}</span><strong>{uploadPercent}%</strong></div><progress max="100" value={uploadPercent} aria-label="Upload progress"/><Button className="w-full" variant="outline" onClick={()=>uploadController.current?.abort()}><X size={16}/> Cancel upload</Button></>:<Button className="w-full" size="lg" disabled={!files.length||validating} onClick={()=>void submit()}><Zap size={18}/> Process {files.length||''} {files.length===1?'image':'images'}</Button>}
        </aside>
      </div>
    </> : <>
      <section className="batch-panel" aria-live="polite">
        <div className="batch-top"><div><div className="batch-title"><h2>Processing progress</h2>{state&&<Status status={state.status}/>}</div><p className="connection"><span className={'connection-dot '+connection}/>{connection==='live'?'Live updates':connection==='complete'?'Batch finished':connection==='reconnecting'?'Reconnecting…':'Connecting…'}</p></div>{state&&!state.terminal&&<Button variant="outline" disabled={cancelling} onClick={()=>void cancel()}>{cancelling?<LoaderCircle className="spin" size={16}/>:<CircleX size={16}/>} Cancel batch</Button>}</div>
        <div className="progress-label"><span>{state?state.processed+' of '+state.total+' images processed':'Loading batch…'}</span><strong>{state?.progress_percent??0}%</strong></div>
        <progress max="100" value={state?.progress_percent??0} aria-label="Processing progress"/>
        <div className="stats-grid">{[{label:'Completed',value:state?.done},{label:'Failed',value:state?.failed},{label:'Cancelled',value:state?.cancelled},{label:'In progress',value:state?.processing},{label:'Queued',value:state?.queued},{label:'Elapsed',value:state?formatDuration(state.processing_ms):undefined}].map(s=><div key={s.label}><span>{s.label}</span><strong>{s.value??'—'}</strong></div>)}</div>
        {state?.terminal&&state.status==='done'&&<div className="success-note"><Check size={17}/> All images processed. Your results are ready.</div>}
      </section>
      {requestError&&<div className="error-box" role="alert"><AlertCircle size={18}/><div><strong>Could not update batch</strong><p>{requestError}</p></div><Button size="sm" variant="outline" onClick={()=>{setConnection('connecting');setRequestError('');setRetry(x=>x+1)}}>Retry</Button></div>}
      <div className="results-header"><div><h2>Results <span>{result?.images.length??0}</span></h2><p>Choose a size to preview or download.</p></div><Button variant="outline" disabled={refreshing} onClick={()=>void refresh()}><RefreshCw size={16} className={refreshing?'spin':''}/> Refresh links</Button></div>
      <div className="filters" aria-label="Filter results">{(['all','done','failed','cancelled'] as const).map(f=><button key={f} aria-pressed={filter===f} className={filter===f?'active':''} onClick={()=>setFilter(f)}>{f==='all'?'All images':f==='done'?'Completed':f[0].toUpperCase()+f.slice(1)}</button>)}</div>
      {shown.length?<div className="results-grid">{shown.map(image=><ResultCard key={image.id} image={image} download={o=>void download(o)}/>)}</div>:<div className="empty-results">{!result?<LoaderCircle className="spin" size={28}/>:<Images size={28}/>}<p>{!result?'Loading results…':'No images in this view.'}</p></div>}
    </>}
  </main>
}
