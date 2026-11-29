import {test} from 'node:test';
import assert from 'node:assert/strict';
import worker, {observe} from './shadow-probe.js';

test('only explicit statuses and independently identified public videos are observed', async t => {
  const row = {isReady:true,isError:false,userInfo:{id:'123',uniqueId:'sample',privateAccount:false},videoList:[{id:'7000000000000000001',authorUniqueId:'sample',privateItem:false},{id:'7000000000000000001',authorUniqueId:'sample',privateItem:false}]};
  t.mock.method(globalThis, 'fetch', async url => String(url).includes('api-live')
    ? Response.json({data:{liveRoom:{status:2}}})
    : new Response('<script id="__FRONTITY_CONNECT_STATE__">'+JSON.stringify({source:{data:{'/embed/@sample':row}}})+'</script>'));
  assert.deepEqual(await observe('sample'), {handle:'sample',live:'live',upload:'verified',video_ids:['7000000000000000001']});
  row.videoList[0].authorUniqueId='other';
  assert.equal((await observe('sample')).upload,'unavailable');
  assert.equal((await worker.fetch()).status,405);
});

test('failed responses never imply offline or a verified upload', async t => {
  t.mock.method(globalThis,'fetch',async () => new Response('blocked',{status:403}));
  assert.deepEqual(await observe('sample'),{handle:'sample',live:'http_403',upload:'http_403'});
});

test('scheduled checks reject bad configuration without network requests', async t => {
  let calls = 0;
  t.mock.method(globalThis,'fetch',async () => { calls++; throw Error('unexpected'); });
  t.mock.method(console,'error',() => {});
  for (const SHADOW_HANDLES of ['', 'x,x', '../foo', 'a,b,c,d,e']) await worker.scheduled({}, {SHADOW_HANDLES});
  assert.equal(calls,0);
});
