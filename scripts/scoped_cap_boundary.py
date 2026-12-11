"""Original-rule boundary check from two dated market-wide source pages.

The wide snapshot screens for overlooked candidates; it never refreshes deep
price/share/ratio histories outside the maintained scope or grants membership.
"""
from __future__ import annotations

from datetime import datetime,timezone
from decimal import Decimal
import json
from pathlib import Path
import re

import pandas as pd

from scripts import scoped_source_consumer as sources
from scripts import st_history_scope as history
from scripts import st_notice_incremental as incremental
from scripts import st_notice_evidence as evidence

URL='https://datacenter-web.eastmoney.com/api/data/v1/get'
FIELDS='SECURITY_CODE,SECUCODE,SECURITY_NAME_ABBR,TRADE_DATE,TOTAL_SHARES,TOTAL_MARKET_CAP,CLOSE_PRICE'


def request_params(day,page):
    return dict(reportName='RPT_VALUEANALYSIS_DET',columns=FIELDS,source='WEB',client='WEB',
        sortColumns='SECURITY_CODE',sortTypes='1',pageSize=5000,pageNumber=page,filter=f"(TRADE_DATE='{day}')")


def read_snapshot(root,spec,day):
    files=spec['files'];directory=spec['directory'];rows=[];stable={};expected=None;page=1
    while True:
        names=[f'page-{page:02d}.json',f'page-{page:02d}.receipt.json'];bodies=[]
        for name in names:
            relative=directory+'/'+name
            path=sources.bound(root,relative);raw=path.read_bytes()
            if files.get(name)!=sources.sha(raw):raise ValueError('Dated boundary page bytes differ')
            stable[relative]=sources.sha(raw);bodies.append(raw)
        raw,receipt_raw=bodies;receipt=json.loads(receipt_raw)
        stamp=datetime.fromisoformat(receipt['fetched_at'])
        close=datetime.fromisoformat(day+'T15:00:00+08:00')
        if (receipt.get('url')!=URL or receipt.get('params')!=request_params(day,page)
                or receipt.get('sha256')!=sources.sha(raw) or receipt.get('tls_verify') is not True
                or stamp.tzinfo is None or not close<=stamp<=datetime.now(timezone.utc)):
            raise ValueError('Boundary source query, TLS or original observation clock differs')
        response=json.loads(raw)
        if response.get('success') is not True:raise ValueError('Boundary source rejected its query')
        payload=response['result'];count=payload['count'];pages=payload['pages'];part=payload['data']
        if (type(count) is not int or type(pages) is not int or count<1 or not 1<=pages<=10
                or pages!=(count+4999)//5000 or not isinstance(part,list) or not part
                or len(part)>5000 or (page<pages and len(part)!=5000)):
            raise ValueError('Boundary source pagination is incomplete')
        if expected is None:expected=(count,pages)
        if expected!=(count,pages):raise ValueError('Boundary source pagination changed')
        for row in part:
            s=row['SECURITY_CODE'];venue=('BJ' if str(s).startswith(('4','8','920')) else
                'SH' if str(s).startswith(('6','9')) else 'SZ' if str(s).startswith(('0','2','3')) else None)
            if (not isinstance(s,str) or re.fullmatch('[0-9]{6}',s) is None or venue is None
                    or row.get('SECUCODE')!=s+'.'+venue or row.get('TRADE_DATE') not in (day,day+' 00:00:00')):
                raise ValueError('Boundary source symbol, venue or session differs')
        rows.extend(part)
        if page==pages:break
        page+=1
    codes=[r['SECURITY_CODE'] for r in rows]
    if len(codes)!=expected[0] or len(set(codes))!=len(codes) or codes!=sorted(codes):
        raise ValueError('Boundary source has missing, duplicate or unordered issuers')
    if set(files)!={Path(n).name for n in stable}:raise ValueError('Boundary archive has undeclared page roles')
    return rows,stable


def _positive(value):
    result=Decimal(str(value))
    if not result.is_finite() or result<=0:raise ValueError('Invalid boundary capitalization input')
    return result


def _active_boundary_symbols(master,day):
    """Require each active issuer, using the boundary's existing BJ/B exclusions."""
    if master.empty or not {'symbol','list_date','delist_date'}<=set(master.columns):
        raise ValueError('Boundary requires the native dated security master')
    symbols=master['symbol']
    if (any(not isinstance(s,str) or re.fullmatch('[0-9]{6}',s) is None for s in symbols)
            or symbols.duplicated().any()):
        raise ValueError('Boundary native security master symbols are invalid or duplicated')
    listed=pd.to_datetime(master['list_date'],errors='raise')
    delisted=pd.to_datetime(master['delist_date'],errors='raise')
    # Match the original row-screen exclusions below. Current ST names do not
    # remove a required source row; PIT ST eligibility is checked separately.
    applicable=~symbols.str.startswith(('4','8','920','200','900'))
    if listed.loc[applicable].isna().any():
        raise ValueError('Boundary native security master lacks an A-share listing date')
    active=(listed<=pd.Timestamp(day))&(delisted.isna()|(delisted>pd.Timestamp(day)))
    return set(symbols.loc[applicable&active])


REVIEWED_FORWARD_DELISTINGS = {
    '002731': ('SZSE', '2014-11-04', '2026-11-13',
               'data/reviewed_forward_delisting/002731-SZSE-2026-124.pdf',
               '26788d351ebfd99bd32b4df65aeaa00f2b528cb5e975ad40b420106a78daaac3'),
    '688121': ('SSE', '2021-09-06', '2026-12-04',
               'data/reviewed_forward_delisting/688121-SSE-2026-128.pdf',
               'd850b8ac19a7df97d54d767b220e0b9273c9ed116e32e249f703926f9caf4ff4'),
}

BOUNDARY_ST_REVIEW_ROOT = "data/reviewed_scoped_st_boundary/"
BOUNDARY_ST_REVIEWS = {
    'AN202612091832530383': ('300167', '2026-12-09', '2026-12-10', 'other',
        '36ef9f2833399f25ae9706259efd59d064f5e052a4b85b9d31cbb57350ba623a',
        '65c4105149b487500345cd18b9b55ee15e4584136ccf73624ac10b170c6bee78'),
}


def reviewed_boundary_st_events(root, symbol, day, notices, events):
    """Bind reviewed bodies only for the market-wide exclusion check."""
    files = {}
    for identity, (issuer, notice_day, effective_day, category, catalog_hash, pdf_hash) in BOUNDARY_ST_REVIEWS.items():
        if issuer != symbol or day < notice_day or identity in events:
            continue
        matching = [row for row in notices if row['announcement_id'] == identity]
        if len(matching) != 1:
            raise ValueError('Whole-market ST evidence has no unique original announcement: '+identity)
        page = BOUNDARY_ST_REVIEW_ROOT + identity + '.json'
        document = BOUNDARY_ST_REVIEW_ROOT + identity + '.pdf'
        catalog = sources.bound(root, page).read_bytes()
        body = sources.bound(root, document).read_bytes()
        if (sources.sha(catalog) != catalog_hash or sources.sha(body) != pdf_hash
                or not body.startswith(b'%PDF-') or b'%%EOF' not in body[-4096:]):
            raise ValueError('Whole-market ST issuer body or original announcement catalog differs: '+identity)
        records = [row for row in json.loads(catalog)['data']['list'] if row['art_code'] == identity]
        if len(records) != 1:
            raise ValueError('Reviewed original announcement record is ambiguous: '+identity)
        original = history._daily_notice_row(records[0], symbol, notice_day, {})
        identity_fields = ('source_provider', 'announcement_id', 'issuer_symbol', 'notice_date',
                           'provider_title', 'title', 'source_url')
        if original is None or any(matching[0].get(name) != original[name] for name in identity_fields):
            raise ValueError('Original whole-market ST announcement identity differs: '+identity)
        events[identity] = dict(original, symbol=symbol, risk_actions={category: True},
                                actual_effective_date=effective_day, sha256=pdf_hash,
                                registry_sha256=sources.sha(catalog), rules_revision=evidence.RULES_REVISION)
        files.update({page: catalog_hash, document: pdf_hash})
    return files


def missing_active_coverage(root, master, day, published_symbols, maintained_symbols):
    missing = _active_boundary_symbols(master, day) - set(published_symbols)
    proof = {}
    for symbol, (exchange, listed, delisted, path, digest) in REVIEWED_FORWARD_DELISTINGS.items():
        if symbol not in missing or day < delisted or symbol in maintained_symbols:
            continue
        row = master.loc[master['symbol'].eq(symbol)].iloc[0]
        # Keep the consumed master intact. Accept a missing row only from the
        # fixed exchange removal date and for the exact frozen issuer identity.
        if (row.get('exchange') != exchange or pd.Timestamp(row['list_date']) != pd.Timestamp(listed)
                or not pd.isna(pd.to_datetime(row['delist_date']))):
            continue
        body = sources.bound(root, path).read_bytes()
        if sources.sha(body) != digest:
            raise ValueError(f'Official {exchange} {symbol} delisting evidence bytes changed')
        missing.remove(symbol)
        proof[path] = digest
    return sorted(missing), proof


def st_exclusions(root,base,symbols,day,authority,witness_dir,*,materialize=False):
    """Source-bounded current-day exclusion, not invented issuer metadata."""
    if not history._ACTIVE_BATCH:
        with history.validated_source_batch(root):
            return st_exclusions(root,base,symbols,day,authority,witness_dir,materialize=materialize)
    manifest=json.loads(sources.bound(root,authority[0]).read_bytes())
    if sources.sha(sources.bound(root,authority[0]).read_bytes())!=authority[1]:
        raise ValueError('Boundary notice archive identity changed')
    closure=history.source_closure(root,*authority)
    closure.pop('.microcap_index_cache/st_notice_archive_pointer.json',None)
    scope=json.loads(history.read_bound(root,manifest['scope']));data=history.validate_scope(root,scope)
    registry,_=evidence._registry(root);rows={s:history.normalized_risk_rows(data,s) for s in symbols}
    cursor=pd.Timestamp(data['end_date'])+pd.Timedelta(days=1)
    for part in manifest.get('daily_increments',[]):
        if part['date']!=str(cursor.date()):raise ValueError('Boundary notice dates are not contiguous')
        history.read_bound(root,part['manifest']);folder=history._path(root,part['manifest']['path']).parent
        verified=incremental.verify_day(folder,part['date'])
        if part['date']<=day:
            for symbol in symbols:
                for item in verified['by_symbol'].get(symbol,[]):
                    row=history._daily_notice_row(item,symbol,part['date'],registry)
                    if row:rows[symbol].append(row)
        cursor+=pd.Timedelta(days=1)
    if cursor<=pd.Timestamp(day):raise ValueError('Boundary notice authority does not reach its cap date')
    excluded={}
    for symbol in symbols:
        if symbol in manifest.get('symbols',{}):
            # Preserve original issuer-specific archives and reviewed identities
            # omitted by the broad category index; never replace them by an
            # incomplete global-risk query.
            native=history.load_scope_archive(root,symbol,data['start_date'],day,manifest,authority[1])
            symbol_rows=native['rows']
        else:
            symbol_rows=[r for r in rows[symbol] if r['notice_date']<=day]
            for art,event in registry.items():
                if (event['symbol']!=symbol or not data['start_date']<=event['notice_date']<=day
                        or any(row['announcement_id']==art for row in symbol_rows)):
                    continue
                row=dict(issuer_symbol=symbol,announcement_id=art,notice_date=event['notice_date'],
                    title=event['title'],source_url=event['source_url'],source_provider=event.get('source_provider','cninfo'))
                if row['source_provider']=='eastmoney':
                    row.update(provider_title=event['provider_title'],title_transform=dict(removed_prefix=event['removed_issuer_prefix']),
                               body_source_url=event['body_source_url'])
                symbol_rows.append(row)
        notices=pd.DataFrame(symbol_rows)
        events=evidence.load_verified_events(root,symbol,data['start_date'],day,notices)
        closure.update(reviewed_boundary_st_events(root, symbol, day, symbol_rows, events))
        intervals=base.freq_mod.build_st_intervals_from_notices(pd.Timestamp(data['start_date']),
            pd.Timestamp(day),notices,verified_events=events)
        if bool(base.freq_mod.build_st_status_series({'st_intervals':intervals},pd.DatetimeIndex([day])).iloc[0]):
            excluded[symbol]=dict(reason='native_PIT_ST',intervals=intervals)
        else:
            relative=witness_dir+'/'+symbol+'.json'
            path=sources.bound(root,relative)
            if not path.is_file() and materialize:
                current=sources.bound(root,'.microcap_index_cache/security_meta/'+symbol+'.json')
                if current.is_file():sources.atomic(path,current.read_bytes())
            if path.is_file():
                raw=path.read_bytes();closure[relative]=sources.sha(raw)
                if not bool(base.freq_mod.build_active_status_series(json.loads(raw),pd.DatetimeIndex([day])).iloc[0]):
                    excluded[symbol]=dict(reason='native_lifecycle')
    return excluded,closure


def verify(root,base,day,caps,scope,spec,authority,*,materialize=False):
    rows,files=read_snapshot(root,spec,day);by_symbol={r['SECURITY_CODE']:r for r in rows}
    master=base.freq_mod.load_security_master()
    missing,delisting_evidence=missing_active_coverage(root,master,day,by_symbol,scope)
    if missing:
        raise ValueError('Whole-market boundary is missing active native A-share issuers: '+','.join(missing))
    ranked=base.build_live_target_members_map({pd.Timestamp(day):caps},pd.DatetimeIndex([day]),{},top_n=100)[pd.Timestamp(day)]
    threshold=(_positive(caps[ranked[-1]]),ranked[-1]);outside=[]
    for symbol,value in caps.items():
        row=by_symbol.get(symbol)
        if row is None or abs(_positive(value)-_positive(row['TOTAL_MARKET_CAP']))>Decimal('0.01'):
            raise ValueError('Native capitalization differs from dated whole-market source: '+symbol)
    for row in rows:
        symbol=row['SECURITY_CODE']
        if row['SECUCODE'].endswith('.BJ') or symbol.startswith(('200','900')):continue
        shares=_positive(row['TOTAL_SHARES']);close=_positive(row['CLOSE_PRICE']);cap=_positive(row['TOTAL_MARKET_CAP'])
        if shares!=shares.to_integral_value() or abs(shares*close-cap)>Decimal('0.01'):
            raise ValueError('Whole-market raw-price/share capitalization identity differs: '+symbol)
        if symbol not in set(scope) and (cap,symbol)<=threshold:outside.append(symbol)
    excluded,closure=st_exclusions(root,base,outside,day,authority,spec['directory']+'/lifecycle',
                                  materialize=materialize) if outside else ({},{})
    escaped=sorted(set(outside)-set(excluded))
    if escaped:
        raise ValueError('Recall potentially eligible issuers into the 300-stock roster: '+','.join(escaped))
    return dict(status='native_scope_boundary_passed',date=day,scope_count=300,
        source_rows=len(rows),outside_exclusions=excluded,top100=ranked,authority=list(authority),
        snapshot=spec,source_files={**files,**closure,**delisting_evidence})
