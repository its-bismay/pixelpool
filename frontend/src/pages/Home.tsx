import { ArrowDown, ArrowRight, ArrowUpRight, Check, Cloud, DownloadSimple as Download, Images, Stack as Layers3, LockKey as LockKeyhole, MonitorArrowUp as MonitorUp, Scan as ScanLine, Lightning as Zap } from '@phosphor-icons/react'
import { buttonVariants } from '@/components/ui/button'

const examples = [
  { name: 'mountain.jpg', color: 'mountain', size: '1280' },
  { name: 'desert.png', color: 'desert', size: '640' },
  { name: 'coast.jpg', color: 'coast', size: '320' },
]
const features = [
  { icon: Layers3, title: 'Bulk processing', text: 'Drop up to 100 JPEG or PNG images and process them together.' },
  { icon: Zap, title: 'Parallel by design', text: 'Concurrent Go workers process independently, so one failed image won’t stop the batch.' },
  { icon: ScanLine, title: 'Three useful sizes', text: 'Get JPEG variants at 1280, 640 and 320 pixels, without upscaling.' },
  { icon: LockKeyhole, title: 'Private storage', text: 'Your results stay in private object storage with temporary download links.' },
]
export function Home() {
  return (
    <main className="home">
      <section className="hero page-shell">
        <div className="hero-copy">
          <div className="eyebrow"><span className="signal-dot"/> BULK IMAGE PROCESSING</div>
          <h1>Resize more.<br/><span>Wait less.</span></h1>
          <p className="hero-description">A faster way to prepare your images for the web. Upload a whole batch, watch it process in real time, and download ready-to-use JPEGs in multiple sizes.</p>
          <div className="hero-actions">
            <a href="#/workspace" data-slot="button" className={buttonVariants({size:"lg"})}>Start processing <ArrowRight size={18}/></a>
            <a href="#how-it-works" className="text-link">See how it works <ArrowDown size={16}/></a>
          </div>
          <div className="hero-details"><span><Check size={15}/> Up to 100 images</span><span><Check size={15}/> No account needed</span></div>
        </div>
        <div className="hero-visual" aria-label="Illustrative preview of the PixelPool processing workflow">
          <div className="visual-orbit orbit-one"/><div className="visual-orbit orbit-two"/>
          <div className="preview-window">
            <div className="preview-top"><span className="preview-dots"><i/><i/><i/></span><span>PixelPool / Batch processor</span><span className="mock-live"><span className="signal-dot"/> Preview</span></div>
            <div className="preview-body">
              <div className="preview-title"><div><span className="mini-label">YOUR BATCH</span><h3>Images, optimized.</h3></div><span className="mock-chip"><Check size={13}/> Complete</span></div>
              <div className="mock-progress"><div/></div>
              <div className="mock-summary"><span>3 of 3 images processed</span><strong>100%</strong></div>
              <div className="mock-images">
                {examples.map((x) => <div className="mock-card" key={x.name}><div className={'art-tile '+x.color}><div className="art-sun"/><div className="art-hill a"/><div className="art-hill b"/><span className="mock-check"><Check size={12}/></span></div><p>{x.name}</p><div><span>JPEG · {x.size}px</span><Download size={14}/></div></div>)}
              </div>
              <div className="preview-bottom"><span><Cloud size={15}/> Results ready to download</span><span><Zap size={14}/> Parallel workers</span></div>
            </div>
          </div>
          <div className="floating-card"><span className="floating-icon"><Images size={23}/></span><div><strong>One upload. Multiple sizes.</strong><small>1280 · 640 · 320 px</small></div></div>
        </div>
      </section>
      <section className="feature-strip page-shell" aria-label="Features">
        {features.map(({icon: Icon,title,text}) => <article key={title}><Icon size={22}/><h3>{title}</h3><p>{text}</p></article>)}
      </section>
      <section className="how-section page-shell" id="how-it-works">
        <div className="section-heading"><div><span className="eyebrow">THE WORKFLOW</span><h2>From upload to done.<br/>In three simple steps.</h2></div><p>Made for developers, designers and anyone who works with a lot of images.</p></div>
        <div className="steps">
          {[{icon:MonitorUp,title:'Add your images',text:'Drag and drop JPEGs and PNGs, or browse your files.'},{icon:Zap,title:'Let PixelPool process',text:'Follow live progress as workers resize and compress your images.'},{icon:Download,title:'Download your results',text:'Preview each output and download the size you need.'}].map(({icon:Icon,title,text},i)=><article key={title}><div className="step-top"><span className="step-icon"><Icon size={25}/></span><span>0{i+1}</span></div><h3>{title}</h3><p>{text}</p></article>)}
        </div>
      </section>
      <section className="bottom-cta page-shell"><div><h2>Make your next batch effortless.</h2><p>Start with a few images or a whole folder.</p></div><a href="#/workspace" data-slot="button" className={buttonVariants({size:"lg"})}>Open workspace <ArrowUpRight size={18}/></a></section>
    </main>
  )
}
