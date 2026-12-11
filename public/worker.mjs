import {analyze} from './engine.mjs';
self.onmessage=async ({data})=>{try{let last=0;const result=await analyze(data.file,{limit:data.limit,onProgress:(fraction,rows)=>{if(performance.now()-last>150||fraction===1){self.postMessage({type:'progress',fraction,rows});last=performance.now();}}});self.postMessage({type:'done',result});}catch(e){self.postMessage({type:'error',message:e.message});}};
