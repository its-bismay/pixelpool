import { useEffect, useState } from 'react'
import { ArrowUpRight, Aperture, GithubLogo as Github } from '@phosphor-icons/react'
import { buttonVariants } from '@/components/ui/button'
import { Home } from '@/pages/Home'
import { Workspace } from '@/pages/Workspace'
import { isBatchId } from '@/api/files'
import './App.css'

function App() {
  const [hash, setHash] = useState(window.location.hash)
  useEffect(()=>{const handler=()=>setHash(window.location.hash);window.addEventListener('hashchange',handler);return()=>window.removeEventListener('hashchange',handler)},[])
  const workspace=hash.startsWith('#/workspace')
  const path=hash.split('/')[2]||''
  const id=isBatchId(path)?path:null
  useEffect(()=>{if(hash.startsWith('#/')||!hash)window.scrollTo({top:0,behavior:'instant'})},[hash])
  return <div className="site">
    <header className="site-header"><div className="nav-shell page-shell">
      <a href="#/" className="brand" aria-label="PixelPool home"><span className="brand-icon"><Aperture size={23} weight="bold"/></span>pixel<span>pool</span><span className="brand-period">.</span></a>
      <nav aria-label="Main navigation"><a className={!workspace?'current':''} href="#/">Home</a><a className={workspace?'current':''} href="#/workspace">Workspace</a>{!workspace&&<a href="#how-it-works">How it works</a>}</nav>
      <div className="nav-actions"><a className="github-link" href="https://github.com/its-bismay/pixelpool" target="_blank" rel="noreferrer" aria-label="GitHub repository"><Github size={20}/></a>{!workspace&&<a href="#/workspace" data-slot="button" className={buttonVariants({size:"sm"})}>Get started <ArrowUpRight size={15}/></a>}</div>
    </div></header>
    {workspace?<Workspace key={id||'new'} batchId={id}/>:<Home/>}
    <footer className="site-footer page-shell"><a href="#/" className="footer-brand"><Aperture size={18}/> PixelPool</a><span>A batch image processor built with Go and React.</span><a href="https://github.com/its-bismay/pixelpool" target="_blank" rel="noreferrer">GitHub <ArrowUpRight size={14}/></a></footer>
  </div>
}

export default App
