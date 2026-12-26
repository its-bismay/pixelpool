export type BatchStatus = 'uploading' | 'queued' | 'processing' | 'done' | 'failed' | 'cancelled'

export interface BatchProgress {
  batch_id: string
  status: BatchStatus
  total: number
  done: number
  failed: number
  cancelled: number
  queued: number
  processing: number
  uploading: number
  workers: number
  processing_ms: number
  created_at: string
  processing_started_at: string | null
  processed: number
  progress_percent: number
  terminal: boolean
}

export interface Output {
  id: string
  width: number
  size_bytes: number
  filename: string
  preview_url: string
  download_url: string
  expires_at: string
}

export interface ImageResult {
  id: string
  original_name: string
  status: BatchStatus
  error: string | null
  created_at: string
  outputs: Output[]
}

export interface BatchResult extends BatchProgress { images: ImageResult[] }

const base = (import.meta.env?.VITE_API_BASE_URL || 'http://localhost:8080').replace(/\/+$/, '')
const batchPath = (id: string) => `${base}/api/batches/${encodeURIComponent(id)}`

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, { ...init, cache: 'no-store' })
  const data = await response.json().catch(() => null)
  if (!response.ok) throw new Error(data?.error || `Request failed (${response.status})`)
  if (!data) throw new Error('Invalid response from the server.')
  return data as T
}

export function getBatch(id: string, signal?: AbortSignal) {
  return request<BatchResult>(batchPath(id), { signal })
}

export function cancelBatch(id: string) {
  return request(batchPath(id) + '/cancel', { method: 'POST' })
}

export function openEvents(id: string) {
  return new EventSource(batchPath(id) + '/events')
}

export function uploadBatch(files: File[], onProgress: (percent: number) => void, signal: AbortSignal) {
  return new Promise<{ batch_id: string; status: BatchStatus; total: number }>((resolve, reject) => {
    const xhr = new XMLHttpRequest()
    const form = new FormData()
    files.forEach(file => form.append('files', file))
    const abort = () => xhr.abort()
    const cleanup = () => signal.removeEventListener('abort', abort)
    xhr.open('POST', base + '/api/batches')
    xhr.upload.onprogress = event => {
      if (event.lengthComputable) onProgress(Math.min(100, Math.round(event.loaded / event.total * 100)))
    }
    xhr.onload = () => {
      cleanup()
      try {
        const data = JSON.parse(xhr.responseText)
        if (xhr.status !== 201 || !data.batch_id) throw new Error(data.error || `Upload failed (${xhr.status})`)
        resolve(data)
      } catch (error) { reject(error) }
    }
    xhr.onerror = () => { cleanup(); reject(new Error('Could not reach PixelPool. Check that the backend is running.')) }
    xhr.onabort = () => { cleanup(); reject(new DOMException('Upload cancelled', 'AbortError')) }
    if (signal.aborted) { reject(new DOMException('Upload cancelled', 'AbortError')); return }
    signal.addEventListener('abort', abort, { once: true })
    xhr.send(form)
  })
}
