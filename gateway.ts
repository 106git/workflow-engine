import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { DatabaseSync } from 'node:sqlite';

type JobState = 'queued' | 'delivery_pending' | 'legacy_failed' | 'delivery_failed' | 'completed';
type Job = { id: string; key: string; payload: string; state: JobState; attempts: number;
  due: number; error: string | null };
const env = process.env;
const writer = env.BRIDGE_WRITER_TOKEN;
const reader = env.BRIDGE_READER_TOKEN;
const secret = env.BRIDGE_WEBHOOK_SECRET;
if (!writer || !reader || !secret || [writer, reader, secret].some(value => value.length < 24)
    || new Set([writer, reader, secret]).size !== 3) {
  throw new Error('Configure three distinct credentials of at least 24 characters');
}
const legacy = env.BRIDGE_LEGACY ?? 'http://127.0.0.1:8091';
const webhook = env.BRIDGE_WEBHOOK ?? legacy + '/webhook';
const parallelism = Number(env.BRIDGE_WORKERS ?? 1);
if (!Number.isInteger(parallelism) || parallelism < 1 || parallelism > 16) {
  throw new Error('BRIDGE_WORKERS must be an integer in [1, 16]');
}
const db = new DatabaseSync(env.BRIDGE_DB ?? 'bridge.sqlite');
db.exec(`
 PRAGMA journal_mode=WAL;
 PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS jobs (
 id TEXT PRIMARY KEY, key TEXT NOT NULL UNIQUE, payload TEXT NOT NULL,
 state TEXT NOT NULL, attempts INTEGER NOT NULL, due INTEGER NOT NULL, error TEXT
 );
 CREATE INDEX IF NOT EXISTS job_schedule ON jobs(state,due);
 CREATE TABLE IF NOT EXISTS audit (
 seq INTEGER PRIMARY KEY, id TEXT NOT NULL, event TEXT NOT NULL, detail TEXT, at INTEGER NOT NULL
 );
 CREATE INDEX IF NOT EXISTS audit_job ON audit(id,seq);
 CREATE TABLE IF NOT EXISTS circuit (
 stage TEXT PRIMARY KEY, failures INTEGER NOT NULL, until_ms INTEGER NOT NULL
 );
`);
const audit = db.prepare('INSERT INTO audit(id,event,detail,at) VALUES(?,?,?,?)');
const update = db.prepare('UPDATE jobs SET state=?, attempts=?, due=?, error=? WHERE id=?');
const find = db.prepare('SELECT * FROM jobs WHERE id=?');
const byKey = db.prepare('SELECT * FROM jobs WHERE key=?');
const next = db.prepare(`SELECT * FROM jobs WHERE due<=? AND id NOT IN (SELECT value FROM json_each(?)) AND
 ((state='queued' AND ? >= COALESCE((SELECT until_ms FROM circuit WHERE stage='queued'),0))
 OR (state='delivery_pending' AND ? >= COALESCE((SELECT until_ms FROM circuit WHERE stage='delivery_pending'),0)))
 ORDER BY due, rowid LIMIT 1`);
const digest = (value: string) => createHash('sha256').update(value).digest();
function transaction<T>(operation: () => T): T {
  db.exec('BEGIN IMMEDIATE');
  try {
    const result = operation();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}
function reply(res: ServerResponse, code: number, body: unknown) {
  res.writeHead(code, {'Content-Type': 'application/json', 'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff'});
  res.end(JSON.stringify(body));
}
function move(job: Job, state: JobState, attempts: number, due: number, error: string | null) {
  update.run(state, attempts, due, error, job.id);
  audit.run(job.id, state, error, Date.now());
}
const active = new Map<string, Promise<void>>();

async function dispatch(job: Job, now: number) {
  const stage = job.state;
  const isDelivery = stage === 'delivery_pending';
  const body = isDelivery ? JSON.stringify({id: job.id, type: 'workflow.completed'}) : job.payload;
  const headers: Record<string,string> = {'Content-Type':'application/json', 'Idempotency-Key':job.id};
  if (isDelivery) {
    const timestamp = String(Math.floor(Date.now()/1000));
    headers['X-Signature-Timestamp'] = timestamp;
    headers['X-Signature'] = createHmac('sha256', secret!).update(timestamp + '.' + body).digest('hex');
  }
  audit.run(job.id, isDelivery ? 'delivery_attempt' : 'legacy_attempt', null, now);
  let failure: string | null = null;
  try {
    const response = await fetch(isDelivery ? webhook : legacy + '/process', {
      method:'POST', body, headers, signal:AbortSignal.timeout(750), redirect:'error',
    });
    await response.body?.cancel();
    if (!response.ok) failure = 'HTTP ' + response.status;
  } catch (error) {
    failure = error instanceof Error ? error.name : 'Transport error';
  }
  transaction(() => {
    if (!failure) {
      db.prepare('DELETE FROM circuit WHERE stage=?').run(stage);
      move(job, isDelivery ? 'completed' : 'delivery_pending', 0, Date.now(), null);
      return;
    }
    const attempts = job.attempts + 1;
    db.prepare(`INSERT INTO circuit VALUES(?,1,0) ON CONFLICT(stage) DO UPDATE SET
        failures=failures+1, until_ms=CASE WHEN failures>=2 THEN ? ELSE until_ms END`)
      .run(stage, Date.now()+1000);
    move(job, attempts >= 4 ? (isDelivery ? 'delivery_failed' : 'legacy_failed') : stage,
         attempts, Date.now()+100*2**(attempts-1), failure);
  });
}
const timer = setInterval(() => {
  while (active.size < parallelism) {
    const now = Date.now();
    const job = next.get(now, JSON.stringify([...active.keys()]), now, now) as Job | undefined;
    if (!job) break;
    // No await between selection and claiming in this single gateway process.
    const task = dispatch(job, now).catch(error => console.error(error))
      .finally(() => { active.delete(job.id); });
    active.set(job.id, task);
  }
}, 40);
const buckets = new Map<string,{minute:number;count:number}>();
async function body(req: IncomingMessage): Promise<unknown> {
  if (req.headers['content-type']?.split(';')[0] !== 'application/json') return null;
  let bytes = 0;
  const parts: Buffer[] = [];
  for await (const chunk of req) {
    const part = Buffer.from(chunk);
    bytes += part.length;
    if (bytes > 8192) {
      // Stop buffering once the body exceeds the configured limit.
      return null;
    }
    parts.push(part);
  }
  try { return JSON.parse(Buffer.concat(parts).toString('utf8')); } catch { return null; }
}
const server = createServer({requestTimeout:5000,headersTimeout:3000}, (req,res) => {
  void route(req,res).catch(error => {
    console.error(error);
    if (!res.headersSent && !res.destroyed) reply(res,500,{error:'internal error'});
  });
});
async function route(req: IncomingMessage,res: ServerResponse) {
  const address = req.url?.split('?')[0];
  if (req.method === 'GET' && address === '/healthz') return reply(res,200,{status:'ready'});
  if (req.method === 'GET' && (address === '/' || address === '/dashboard.js')) {
    const name = address === '/' ? 'index.html' : 'dist/dashboard.js';
    const data = await readFile(new URL('./'+name,import.meta.url));
    res.writeHead(200,{'Content-Type':address==='/'?'text/html; charset=utf-8':'text/javascript; charset=utf-8',
      'Content-Security-Policy':"default-src 'self'; script-src 'self'; frame-ancestors 'none'",
      'X-Content-Type-Options':'nosniff','Cache-Control':'no-store'});
    res.end(data);
    return;
  }
  const value = digest(req.headers.authorization ?? '');
  const role = timingSafeEqual(value,digest('Bearer '+writer)) ? 'writer'
    : timingSafeEqual(value,digest('Bearer '+reader)) ? 'reader' : null;
  if (!role) return reply(res,401,{error:'credentials required'});
  if (req.method !== 'GET' && role !== 'writer') return reply(res,403,{error:'writer required'});
  const minute = Math.floor(Date.now()/60000);
  const bucket = buckets.get(role);
  const count = bucket?.minute===minute ? bucket.count+1 : 1;
  buckets.set(role,{minute,count});
  if (count>120) {
    res.setHeader('Retry-After',String(60-Math.floor(Date.now()/1000)%60));
    return reply(res,429,{error:'rate limit'});
  }
  if (req.method==='GET' && address==='/v1/workflows') {
    return reply(res,200,db.prepare('SELECT id,state,attempts,due,error FROM jobs ORDER BY rowid DESC LIMIT 50').all());
  }
  if (req.method==='POST' && address==='/v1/workflows') {
    const key=req.headers['idempotency-key'];
    if (typeof key!=='string' || !/^[A-Za-z0-9_-]{1,80}$/.test(key)) return reply(res,400,{error:'invalid idempotency key'});
    const data = await body(req);
    if (!data || typeof data!=='object' || !('reference' in data)
        || Object.keys(data).length!==1 || typeof data.reference!=='string'
        || !/^[A-Za-z0-9_-]{1,80}$/.test(data.reference)) return reply(res,400,{error:'invalid reference'});
    const payload=JSON.stringify({reference:data.reference});
    const result = transaction(() => {
      const existing=byKey.get(key) as Job | undefined;
      if (existing) return {id:existing.id, conflict:existing.payload!==payload};
      const id=randomUUID();
      db.prepare("INSERT INTO jobs VALUES(?,?,?,'queued',0,?,NULL)").run(id,key,payload,Date.now());
      audit.run(id,'queued',null,Date.now());
      return {id,conflict:false};
    });
    return result.conflict ? reply(res,409,{error:'key already used'}) : reply(res,202,{id:result.id});
  }
  const match=address?.match(/^\/v1\/workflows\/([0-9a-f-]{36})(\/replay)?$/);
  if (match) {
    const job=find.get(match[1]) as Job | undefined;
    if (!job) return reply(res,404,{error:'workflow missing'});
    if (req.method==='GET' && !match[2]) {
      const history=db.prepare('SELECT event,detail,at FROM audit WHERE id=? ORDER BY seq DESC LIMIT 100').all(job.id);
      return reply(res,200,{id:job.id,state:job.state,attempts:job.attempts,error:job.error,history});
    }
    if (req.method==='POST' && match[2]) {
      const target = job.state==='legacy_failed'?'queued':job.state==='delivery_failed'?'delivery_pending':null;
      if (!target) return reply(res,409,{error:'workflow is not terminal failed'});
      transaction(() => {
        audit.run(job.id,'replay_requested','writer',Date.now());
        move(job,target,0,Date.now(),null);
      });
      return reply(res,202,{id:job.id});
    }
  }
  reply(res,404,{error:'route missing'});
}
server.listen(Number(env.BRIDGE_PORT ?? 8090),env.BRIDGE_BIND ?? '127.0.0.1');
function shutdown() {
  clearInterval(timer);
  server.close(() => { void Promise.allSettled([...active.values()]).then(() => db.close()); });
}
process.once('SIGINT',shutdown);
process.once('SIGTERM',shutdown);
