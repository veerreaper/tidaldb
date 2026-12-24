import {spawn} from 'node:child_process'
import assert from 'node:assert/strict'
import {once} from 'node:events'
const server=spawn('target/release/tidaldb',['--debug'],{stdio:['ignore','pipe','inherit']})
const origin='http://127.0.0.1:7878'
try{
 await Promise.race([once(server.stdout,'data'),once(server,'exit').then(()=>{throw Error('startup')})])
 const html=await (await fetch(origin)).text()
 assert.match(html,/Storage explorer/)
 new Function(html.split('<script>')[1].split('</script>')[0])
 assert.equal((await fetch(origin+'/flush',{method:'POST'})).status,403)
 for(const op of ['state','sequential','random','write-heavy','read-heavy','flush','compact']){
 const r=await fetch(origin+'/'+op,{method:op==='state'?'GET':'POST',headers:{origin,'x-demo':'1'}})
 assert.equal(r.status,200)
 const d=await r.json()
 assert.equal(d.stats.length,5)
 assert.ok(d.tables.length)
 console.log(op,d.seq,d.merges)
 }
}finally{server.kill()}
