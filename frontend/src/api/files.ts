export const MAX_FILES = 100
export const MAX_BYTES = 10 * 1024 * 1024
export const MAX_PIXELS = 40_000_000

export function fileError(file: Pick<File, 'name' | 'type' | 'size'>): string | null {
  if (!['image/jpeg', 'image/png'].includes(file.type) && !(file.type === '' && /\.(jpg|jpeg|png)$/i.test(file.name))) return 'Only JPEG and PNG files are supported.'
  if (!file.size) return 'This file is empty.'
  if (file.size > MAX_BYTES) return 'File exceeds the 10 MB limit.'
  return null
}

export async function validateFile(file: File): Promise<string | null> {
  const error = fileError(file)
  if (error) return error
  // The backend validates headers and full content authoritatively. Inspect
  // JPEG/PNG headers in the browser instead of decoding potentially huge images.
  const data = new DataView(await file.arrayBuffer())
  const dimensions = inspectDimensions(data)
  if (!dimensions) return 'Invalid or corrupted JPEG/PNG header.'
  if (dimensions.width * dimensions.height > MAX_PIXELS) return 'Image exceeds 40 megapixels.'
  return null
}

export function inspectDimensions(data: DataView): { width: number; height: number } | null {
  const n = data.byteLength
  if (n >= 33 && data.getUint32(0) === 0x89504e47 && data.getUint32(4) === 0x0d0a1a0a && data.getUint32(8) === 13 && data.getUint32(12) === 0x49484452) {
    const width = data.getUint32(16), height = data.getUint32(20)
    return width && height ? { width, height } : null
  }
  if (n < 4 || data.getUint16(0) !== 0xffd8) return null
  let i = 2
  while (i < n) {
    if (data.getUint8(i++) !== 0xff) return null
    while (i < n && data.getUint8(i) === 0xff) i++
    if (i >= n) return null
    const marker = data.getUint8(i++)
    if (marker === 0xda || marker === 0xd9) return null
    if (marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue
    if (i + 2 > n) return null
    const length = data.getUint16(i)
    if (length < 2 || i + length > n) return null
    if ([0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf].includes(marker) && length >= 8) {
      const height = data.getUint16(i + 3), width = data.getUint16(i + 5)
      return width && height ? { width, height } : null
    }
    i += length
  }
  return null
}

export function formatBytes(bytes: number) {
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`
  return `${bytes} B`
}
export function formatDuration(ms: number) {
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`
}
export const isBatchId = (id: string) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)
