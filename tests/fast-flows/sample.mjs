import fs from 'node:fs';
import assert from 'node:assert/strict';
import { differ, pictures } from './kit/pictures.ts';
import { cut } from './kit/plan.ts';

const root = process.argv[2], json = f => JSON.parse(fs.readFileSync(f, 'utf8'));
const rounds = ['control', 'first', 'second', 'changes'];
const read = (name) => {
  const dir = root + '/' + name;
  const r = json(dir + '/' + name + '.result.json');
  assert.equal(r.exit, 0);
  assert.equal(r.results.length, 10);
  const byId = new Map();
  for (const {id, shots, ok} of r.results) {
    assert(ok);
    const pairs = new Map();
    for (let i=0; i<shots.length; i+=2) {
      const {step, file} = shots[i];
      assert.equal(shots[i+1].step, step + ', other look');
      assert(!pairs.has(step));
      pairs.set(step, [file, shots[i+1].file].map(f => dir + '/pictures/' + f));
    }
    byId.set(id, pairs);
  }
  return {...r, byId};
};
const [control, a, b, changed] = rounds.map(read);
const times = json('times.json'), population = Object.keys(times.flows).sort((x,y)=>times.flows[x]-times.flows[y]);
const decile = id => Math.floor(population.indexOf(id)*10/population.length);
const ids = [...a.byId.keys()].sort((x,y)=>decile(x)-decile(y));
assert.deepEqual(ids.map(decile), ids.map((_,i)=>i));
const sum = xs => xs.reduce((a,b)=>a+b,0);
const mean = xs => sum(xs)/xs.length;
const action = s => s.startsWith('0 action ');
const ms = (name) => {
  const reports = fs.readdirSync('.e2e').filter(f=>f.startsWith(name+'-') && !f.includes('-warm-'));
  assert.equal(reports.length, 1);
  const rows = json('.e2e/'+reports[0]+'/report.json').run.results;
  return rows.flatMap(r=>r.attempts[0].steps.filter(s=>s.api==='test.step' && action(s.label)).map(s=>s.durationMs));
};
const cache = new Map();
function delta(l,r) {
  assert(l && r);
  const key = [l,r].map(f=>f.split('/').pop()).sort().join('/');
  if (l.split('/').pop()===r.split('/').pop()) return null;
  if (!cache.has(key)) cache.set(key,differ(fs.readFileSync(l),fs.readFileSync(r)));
  return cache.get(key);
}
const same = (x,y) => x.every((f,i)=>!delta(f,y[i]));
const distinct = (shots, prior=[]) => {
  const unique = [...prior];
  for (const s of shots) if (!unique.some(t=>same(s[1],t[1]))) unique.push(s);
  return unique.slice(prior.length);
};
const album = root+'/reference';
pictures(root+'/first','',album,'same build');
const t = performance.now();
pictures(root+'/second',album+'/album',root+'/diff','same build');
const compareMs = performance.now()-t;
const seeded = pictures(root+'/changes',album+'/album',root+'/edits','same build');
for (const c of json(root+'/diff/changes.json')) console.log('Drift',c.flow,c.step,c.look,c.pixels,c.box);
const probes = new Map([['task: add a subtask',['word','0 action 2 locator.click']],['goal: add one',['move','0 action 3 locator.fill']],["chat: answer the agent's question",['colour','0 action 2 locator.click']]]);
const found = [];
let steps=0, old=0, actions=0, newStates=0, stable=0, oldDiff=0, rawDiff=0, newDiff=0, goNew=0, exact=0, onlyActions=0;
const counts = [], stableCounts = [];
for (const id of ids) {
  const first = a.byId.get(id), second = b.byId.get(id), edit = changed.byId.get(id);
  const original = [...first].filter(([s])=>!action(s)), extra = [...first].filter(([s])=>action(s));
  for (const other of [second,edit]) assert.deepEqual([...other.keys()],[...first.keys()]);
  assert.deepEqual([...control.byId.get(id).keys()],original.map(([s])=>s));
  const earlier = distinct(original), novel = distinct(extra,earlier);
  const drift = ([s,pair]) => !same(pair,second.get(s));
  const bad = novel.filter(drift);
  // Do not credit a fresh navigation before the flow's own first check: e.g. the chat's
  // step-specific breadcrumb mask alone can make that page appear to be new.
  const usable = novel.filter(row => !drift(row) && row[0] !== '0 action 1 go');
  const kept = usable.length;
  const edits = [...first].filter(([s,p])=>!same(p,edit.get(s))).map(([s])=>s);
  const [kind,target] = probes.get(id.split(' | ')[0]) ?? [];
  if (kind && novel.some(([s,p])=>s===target && !drift([s,p])) && edits.includes(target)
    && seeded.some(c=>c.flow===id && c.step===target.slice(2))) {
    found.push(kind);
    console.log(kind, first.get(target).map((p,i)=>delta(p,edit.get(target)[i])));
  }
  console.log(JSON.stringify({id,steps:original.length,old:earlier.length,actions:extra.length,new:novel.map(([s])=>s),kept:usable.map(([s])=>s),drift:[...first].filter(drift).map(([s])=>s),edits}));
  steps+=original.length; old+=earlier.length; actions+=extra.length;
  onlyActions+=distinct(extra).length;
  exact+=new Set([...first.values()].map(p=>p.map(f=>f.split('/').pop()).join('/'))).size;
  newStates+=novel.length; stable+=kept; newDiff+=bad.length;
  oldDiff+=original.filter(drift).length; rawDiff+=extra.filter(drift).length;
  goNew+=novel.filter(([s])=>s.endsWith(' go')).length;
  counts.push(extra.length);
  stableCounts.push(kept);
}
const capture = [...ms('first'),...ms('second')];
const sorted = [...capture].sort((x,y)=>x-y);
const actionMix = [...a.byId.values()].flatMap(m=>[...m.keys()].filter(action).map(s=>s.split(' ').at(-1)));
const mix = Object.fromEntries([...new Set(actionMix)].map(k=>[k,actionMix.filter(s=>s===k).length]));
assert.equal(capture.length,actions*2);
const extraWall = mean([a.seconds,b.seconds])-control.seconds;
const work = r=>sum(r.results.map(v=>v.seconds+v.open));
const extraWork = mean([work(a),work(b)])-work(control);
const marginalRange = [a,b].map(r=>(work(r)-work(control))*1000/actions);
const overhead = control.seconds-work(control)/2;
const units = population.map(id=>{ const [flow,role,size]=id.split(' | '); return {id,flow,role,size}; });
function model(cost) {
  const flows = Object.fromEntries(population.map(id=>[id,times.flows[id]+counts[decile(id)]*cost]));
  const shares = cut(units,{...times,flows},150,2);
  return {maxLane:shares[0].seconds, withOverhead:shares[0].seconds+overhead, slowFlow:shares[0].units[0].id};
}
console.log('TOTAL',JSON.stringify({steps,old,actions,onlyActions,exact,goNew,newStates,stable,oldDiff,rawDiff,newDiff,found,
  projectedAdditional:population.reduce((n,id)=>n+stableCounts[decile(id)],0),projectedTotal:(old+stable)*population.length/10,
  seconds:[control.seconds,a.seconds,b.seconds],extraWall,extraWork,overhead,mix,marginalRange,meanCaptureMs:mean(capture),medianCaptureMs:sorted[actions],compareMs,
  marginalMsPerAction:1000*extraWork/actions,msPerStableAddition:1000*extraWork/stable,
  base:model(0),incremental:model(extraWork/actions),gross:model(mean(capture)/1000)}));
assert.deepEqual(found.sort(),['colour','move','word']);
