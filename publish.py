#!/usr/bin/env python3
"""PaidToPlay static data publisher.

Reads each platform server's read-only export and writes the files the app
reads, into ./site/v1/:
  cfg-<platform>.json        public config (switches, units, ads, mirrors)
  texts-<platform>.json      server texts, all languages (changes rarely)
  f/<platform>/<CC>.json     that country's full list (no cap, server order)
  f/<platform>/XX.json       default for countries without a file
  index.json                 file list + content hashes (for checks)
Each platform comes only from its own server (separate servers rule).

Env: SRV_ANDROID / SRV_IOS = '<exec url>|<export key>' (Actions secrets).
Optional: CHUNK (countries per call, default 8), PAR (parallel calls, default 4).
If a platform's export fails, its previous files are kept (copied from the
live base) so a bad run never empties the app; the run then exits non-zero.
"""
import concurrent.futures as cf, hashlib, json, os, sys, time, urllib.parse, urllib.request

OUT = os.path.join(os.getcwd(), 'site')
LIVE = os.environ.get('LIVE_BASE', 'https://paidtoplay.github.io/d/')
CHUNK = int(os.environ.get('CHUNK', '8'))
PAR = int(os.environ.get('PAR', '4'))
PLATS = ['android', 'ios']


def get(url, timeout=330):
    last = None
    for i in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'ptp-publisher'}), timeout=timeout) as r:
                return json.loads(r.read().decode('utf-8'))
        except Exception as e:  # noqa
            last = e
            time.sleep(5 * (i + 1))
    raise RuntimeError('fetch failed: %s' % type(last).__name__)


def call(srv, **q):
    url, key = srv.split('|', 1)
    q['action'] = 'export'
    q['key'] = key
    j = get(url + ('&' if '?' in url else '?') + urllib.parse.urlencode(q))
    if not j.get('ok'):
        raise RuntimeError('export refused')
    return j


def dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    data = json.dumps(obj, separators=(',', ':'), ensure_ascii=False, sort_keys=True).encode('utf-8')
    open(path, 'wb').write(data)
    return hashlib.sha1(data).hexdigest()[:12]


PREV = {}  # rel -> [hash, ts] from the live index: unchanged files keep their bytes (ETag / 304)


def stamp(rel, obj, ts):
    h = body_hash(obj)
    p = PREV.get(rel)
    return dict(obj, v=h, ts=p[1] if p and p[0] == h else ts)


def body_hash(obj):
    o = dict(obj); o.pop('ts', None); o.pop('v', None)
    return hashlib.sha1(json.dumps(o, sort_keys=True, separators=(',', ':')).encode()).hexdigest()[:12]


def default_list(feeds):
    """XX: offers every country can take (countries empty / ALL), best first."""
    seen, items = set(), []
    for cc, f in feeds.items():
        for o in f.get('items', []):
            cs = o.get('countries')
            if isinstance(cs, str):
                cs = [c for c in cs.replace(' ', ',').split(',') if c]
            if o.get('kind', 'offer') == 'offer' and (not cs or 'ALL' in [str(c).upper() for c in cs]):
                if o.get('id') in seen:
                    continue
                seen.add(o.get('id')); items.append(o)
    items.sort(key=lambda o: -(float(o.get('payout_usd') or o.get('value_usd') or 0)))
    base = dict(feeds.get('US') or next(iter(feeds.values()), {}) or {})
    base.update({'items': items, 'country': 'XX', 'total': len(items), 'next': None})
    return base


def publish(plat, srv, ts):
    head = call(srv, cfg='1', ccs='list')
    cfg, ccs = head['cfg'], head.get('countries') or ['US']
    chunks = [ccs[i:i + CHUNK] for i in range(0, len(ccs), CHUNK)]
    feeds, failed = {}, []
    with cf.ThreadPoolExecutor(PAR) as ex:
        futs = {ex.submit(call, srv, ccs=','.join(c)): c for c in chunks}
        for fu in cf.as_completed(futs):
            try:
                j = fu.result()
                feeds.update(j.get('feeds') or {})
                failed += (j.get('failed') or []) + (j.get('left') or [])
            except Exception:
                failed += futs[fu]
    if not feeds:
        raise RuntimeError('no country lists')
    files = {}
    texts = cfg.pop('texts', {}) or {}
    for rel, obj in (('v1/cfg-%s.json' % plat, cfg), ('v1/texts-%s.json' % plat, {'texts': texts})):
        o = stamp(rel, obj, ts)
        dump(os.path.join(OUT, rel), o); files[rel] = [o['v'], o['ts']]
    feeds['XX'] = default_list({k: v for k, v in feeds.items()})
    counts = {}
    for cc, f in feeds.items():
        rel = 'v1/f/%s/%s.json' % (plat, cc)
        f = stamp(rel, f, ts)
        dump(os.path.join(OUT, rel), f); files[rel] = [f['v'], f['ts']]
        counts[cc] = len([o for o in f.get('items', []) if o.get('kind', 'offer') == 'offer'])
    for cc in failed:  # keep the last good copy of a country that failed this run
        rel = 'v1/f/%s/%s.json' % (plat, cc)
        if rel in files:
            continue
        try:
            o = get(LIVE + rel, 60); dump(os.path.join(OUT, rel), o); files[rel] = [o.get('v'), o.get('ts')]
        except Exception:
            pass
    return files, counts, failed, cfg.get('cpa_enabled')


def keep_previous(plat):
    """Copies the live files of a platform whose export failed this run."""
    files = {}
    for rel, h in PREV.items():
        if ('-%s.json' % plat) in rel or ('/f/%s/' % plat) in rel:
            try:
                dump(os.path.join(OUT, rel), get(LIVE + rel, 60)); files[rel] = h
            except Exception:
                pass
    return files


def main():
    ts = int(time.time() * 1000)
    os.makedirs(OUT, exist_ok=True)
    try:
        for rel, h in (get(LIVE + 'v1/index.json', 60).get('files') or {}).items():
            if isinstance(h, list) and len(h) == 2:
                PREV[rel] = h
    except Exception:
        pass
    allf, report, bad = {}, {}, False
    for plat in PLATS:
        srv = os.environ.get('SRV_' + plat.upper(), '')
        if '|' not in srv:
            print(plat, 'not configured'); bad = True; allf.update(keep_previous(plat)); continue
        try:
            files, counts, failed, cpa = publish(plat, srv, ts)
            allf.update(files)
            report[plat] = {'countries': len(counts), 'offers_total': sum(counts.values()), 'cpa': cpa, 'failed': failed,
                            'US': counts.get('US'), 'XX': counts.get('XX')}
            if failed:
                bad = True
        except Exception as e:
            print(plat, 'export failed:', str(e)[:80]); bad = True
            allf.update(keep_previous(plat))
    same = not os.environ.get('FORCE') and bool(PREV) and {k: v[0] for k, v in allf.items()} == {k: v[0] for k, v in PREV.items()}
    gh = os.environ.get('GITHUB_OUTPUT')
    if gh:
        open(gh, 'a').write('changed=%s\n' % ('false' if same else 'true'))
    print('content changed:', not same)
    dump(os.path.join(OUT, 'v1', 'index.json'), {'ts': ts, 'files': allf, 'report': report})
    open(os.path.join(OUT, 'robots.txt'), 'w').write('User-agent: *\nDisallow: /\n')
    open(os.path.join(OUT, 'index.html'), 'w').write('')
    open(os.path.join(OUT, '.nojekyll'), 'w').write('')
    print(json.dumps(report))
    sys.exit(1 if bad and not report else 0)


if __name__ == '__main__':
    main()
