"""Instagram Graph API publisher (replaces Metricool). Stdlib + httpx only.

The Graph API publishes immediately (no scheduled_publish_time for Reels/Stories), so scheduling = a queue file plus a runner
that fires every ~10 minutes (GitHub Actions in the media repo) and publishes whatever is due.

  python -m app.igapi enqueue <queue.json> [extra_items.json]   out/batch.json (+ extras) -> queue items (idempotent by id)
  python -m app.igapi run <queue.json> <published.json> [--dry]   publish due items; record result; never double-posts
  python -m app.igapi check                                       token + account sanity check (no posting)
  python -m app.igapi refresh                                     print a refreshed 60-day token (Instagram Login tokens)

Env: IG_ACCESS_TOKEN, IG_USER_ID; optional IG_GRAPH_HOST (default https://graph.instagram.com), IG_GRAPH_VERSION (default v23.0).
Queue item: {id, type: REEL|POST|STORY|TRIAL_REEL, at: ISO8601 with offset, caption, media_urls[], cover_url, live: bool}.
Items with live=false are skipped (draft). Types: REEL one video; POST one image or >=2 (carousel); STORY one image or video."""
import os, sys, json, time, argparse, datetime as dt
import httpx

HOST = os.environ.get('IG_GRAPH_HOST', 'https://graph.instagram.com'); VER = os.environ.get('IG_GRAPH_VERSION', 'v23.0')
TYPES = ('REEL', 'POST', 'STORY', 'TRIAL_REEL')
is_video = lambda u: u.split('?')[0].lower().endswith(('.mp4', '.mov'))

class IG:
    def __init__(self, token=None, uid=None, client=None):
        self.token = token or os.environ['IG_ACCESS_TOKEN']; self.uid = uid or os.environ['IG_USER_ID']
        self.c = client or httpx.Client(timeout=120)
    def _req(self, method, path, **kw):
        r = self.c.request(method, f'{HOST}/{VER}/{path}', headers={'Authorization': f'Bearer {self.token}'}, **kw)
        try: j = r.json()
        except Exception: j = {'raw': r.text[:300]}
        if r.status_code >= 400 or 'error' in j: raise RuntimeError(f'{method} {path}: {r.status_code} {json.dumps(j)[:500]}')
        return j
    def container(self, **params):
        return self._req('POST', f'{self.uid}/media', json={k: v for k, v in params.items() if v is not None})['id']
    def wait(self, cid, tries=60, gap=5):
        for _ in range(tries):
            s = self._req('GET', cid, params={'fields': 'status_code,status'})
            if s.get('status_code') == 'FINISHED': return
            if s.get('status_code') in ('ERROR', 'EXPIRED'): raise RuntimeError(f'container {cid}: {s}')
            time.sleep(gap)
        raise TimeoutError(f'container {cid} not FINISHED')
    def publish_container(self, cid):
        self.wait(cid); return self._req('POST', f'{self.uid}/media_publish', json={'creation_id': cid})['id']
    def publish(self, it):
        t, urls, cap = it['type'], it['media_urls'], it.get('caption')
        if t in ('REEL', 'TRIAL_REEL'):
            if not is_video(urls[0]): raise ValueError('reel needs a video url')
            return self.publish_container(self.container(media_type='REELS', video_url=urls[0], caption=cap, cover_url=it.get('cover_url'), share_to_feed=True if t == 'REEL' else None,
                                                         trial_params={'graduation_strategy': 'MANUAL'} if t == 'TRIAL_REEL' else None))
        if t == 'STORY':   # stories take no caption
            k = 'video_url' if is_video(urls[0]) else 'image_url'
            return self.publish_container(self.container(media_type='STORIES', **{k: urls[0]}))
        if t == 'POST':
            if len(urls) == 1: return self.publish_container(self.container(image_url=urls[0], caption=cap))
            kids = []
            for u in urls:
                cid = self.container(**{'video_url' if is_video(u) else 'image_url': u}, is_carousel_item=True, **({'media_type': 'VIDEO'} if is_video(u) else {})); self.wait(cid); kids.append(cid)
            return self.publish_container(self.container(media_type='CAROUSEL', children=kids, caption=cap))
        raise ValueError(f'unknown type {t}')
    def me(self): return self._req('GET', 'me', params={'fields': 'user_id,username,account_type'})
    def refresh(self): return httpx.get(f'{HOST}/refresh_access_token', params={'grant_type': 'ig_refresh_token', 'access_token': self.token}, timeout=60).json()

def _load(p, d): return json.load(open(p)) if os.path.exists(p) else d
def _save(p, o): json.dump(o, open(p, 'w'), ensure_ascii=False, indent=1)

def enqueue(queue_path, extras=None, batch_path=None):
    """Merge out/batch.json items (type from kind) and extra items into the queue, keyed by id."""
    q = {i['id']: i for i in _load(queue_path, [])}
    batch = _load(batch_path or os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), 'out', 'batch.json'), {'items': []})
    new = [dict(id=b['calendar_id'], type='REEL' if b['kind'] == 'reel' else 'POST', at=b['date'], caption=b['caption'], media_urls=b['media_urls'], cover_url=b.get('cover_url'), live=b['live'])
           for b in batch['items']] + list(extras or [])
    for n in new:
        assert n['type'] in TYPES and n['media_urls'] and dt.datetime.fromisoformat(n['at']).tzinfo, f'bad item {n.get("id")}'
        q.setdefault(n['id'], n)
    _save(queue_path, sorted(q.values(), key=lambda i: i['at'])); return len(new)

def run(queue_path, pub_path, now=None, dry=False, ig=None, grace_h=6):
    """Publish items due now. Records 'attempting' BEFORE the publish call so a crash can never cause a duplicate; late items (> grace_h) are marked missed."""
    now = now or dt.datetime.now(dt.timezone.utc); q = _load(queue_path, []); done = _load(pub_path, {}); out = []
    for it in q:
        at = dt.datetime.fromisoformat(it['at'])
        if it['id'] in done or at > now or not it.get('live'): continue
        if now - at > dt.timedelta(hours=grace_h): done[it['id']] = dict(status='missed', at=now.isoformat()); out.append((it['id'], 'missed')); continue
        if dry: out.append((it['id'], 'would publish')); continue
        done[it['id']] = dict(status='attempting', at=now.isoformat()); _save(pub_path, done)
        try:
            ig = ig or IG(); mid = ig.publish(it); done[it['id']] = dict(status='published', media_id=mid, at=dt.datetime.now(dt.timezone.utc).isoformat()); out.append((it['id'], 'published ' + mid))
        except Exception as e:
            done[it['id']] = dict(status='failed', error=str(e)[:400], at=now.isoformat()); out.append((it['id'], 'FAILED ' + str(e)[:200]))
        _save(pub_path, done)
    if not dry: _save(pub_path, done)
    return out

if __name__ == '__main__':
    p = argparse.ArgumentParser(); s = p.add_subparsers(dest='c')
    a = s.add_parser('enqueue'); a.add_argument('queue'); a.add_argument('extras', nargs='?')
    a = s.add_parser('run'); a.add_argument('queue'); a.add_argument('published'); a.add_argument('--dry', action='store_true')
    s.add_parser('check'); s.add_parser('refresh')
    x = p.parse_args()
    if x.c == 'enqueue': print('queued', enqueue(x.queue, _load(x.extras, []) if x.extras else None))
    elif x.c == 'run':
        res = run(x.queue, x.published, dry=x.dry); print(json.dumps(res, indent=1)); sys.exit(1 if any('FAILED' in r for _, r in res) else 0)
    elif x.c == 'check': print(json.dumps(IG().me()))
    elif x.c == 'refresh': print(json.dumps(IG().refresh()))
