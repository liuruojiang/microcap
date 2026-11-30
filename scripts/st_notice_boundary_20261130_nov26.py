"""Exact November 30 observation of the immutable November 26 catalog."""

from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _selectors
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_boundary_20261127_nov26 import PREVIOUS, reviewed_boundary as reviewed_on_nov27
from scripts.st_notice_evidence import StNoticeEvidenceError

OBSERVED = '237b38582c9950708a0cf8337d81e6af2aa155fe05fb9f73d6d9d0893f8a0ea4'
OBSERVATION_FLOOR = datetime.fromisoformat('2026-11-30T09:00:00+08:00')
DOCUMENT_DIR = 'data/st_notice_boundary_reviews/reviewed_20261130_nov26'
INVESTOR_ADDITIONS = {
    'AN202611271832097703': '000062',
    'AN202611271832097704': '002351',
    'AN202611271832101409': '300745',
}
NAME_CHANGES = ('AN202611251832040111', 'AN202611251832040112')
BOND_CHANGE = 'AN202611261832071307'
DOCUMENTS = {
    'AN202611251832040111': 'b552a7f6ae0e81a7eb7f23cae3afd81e2d5d5c9860984bd3a5aaf76b913ac84a',
    'AN202611251832040112': 'f03ac63bb98f44bbd5b49b4364a0fc23ecd2ba5553f95fb2399d44c60361c2ed',
    BOND_CHANGE: 'dab4aaacc25f41a66f027c67dcffdea6d979cc7046ccb9fd21565d80c3b94692',
    'AN202611271832097703': '5f155a36d8aae7927e2431ecf75951958541fc58355b7b311ebb5d4d4b1ec1e1',
    'AN202611271832097704': 'e0126c4e8c0e88bf7fc0b715a68b024b8cf096f388547bda9d95304702905dd4',
    'AN202611271832101409': '9807b021a2a8c4517fa779eb6a0cd40bfcad70f8a9b67e8ad3593adb1483eee2',
}
SOURCE_FILES = ['scripts/st_notice_boundary_20261130_nov26.py'] + [
    f'{DOCUMENT_DIR}/{identity}{suffix}'
    for identity in DOCUMENTS for suffix in ('.pdf', '.receipt.json')
]


def verify_documents():
    directory = Path(__file__).resolve().parents[1] / DOCUMENT_DIR
    for identity, digest in DOCUMENTS.items():
        raw = (directory / f'{identity}.pdf').read_bytes()
        receipt = json.loads((directory / f'{identity}.receipt.json').read_bytes())
        url = f'https://pdf.dfcfw.com/pdf/H2_{identity}_1.pdf'
        start = datetime.fromisoformat(receipt['observed_start'])
        end = datetime.fromisoformat(receipt['observed_end'])
        if (sha256(raw).hexdigest() != digest
                or not raw.startswith(b'%PDF-') or b'%%EOF' not in raw[-1024:]
                or receipt['url'] != url or receipt['actual_url'] != url
                or receipt['http_status'] != 200 or receipt['tls_verification'] is not True
                or receipt['raw_sha256'] != digest or receipt['bytes'] != len(raw)
                or start.tzinfo is None or end.tzinfo is None
                or not OBSERVATION_FLOOR <= start <= end <= datetime.now(timezone.utc)):
            raise StNoticeEvidenceError('November 30 exact catalog document differs')


def reviewed_boundary(previous, current, precision):
    if (sha256(canonical(stable(previous))).hexdigest() != PREVIOUS
            or sha256(canonical(stable(current))).hexdigest() != OBSERVED):
        return None

    from microcap_top100_mom16_biweekly_live_v2_0 import freq_mod

    prior_view = deepcopy(current)
    for identity, symbol in INVESTOR_ADDITIONS.items():
        row = prior_view.pop(identity)
        if [entry['stock_code'] for entry in row['codes'] if entry['ann_type'] == 'INV'] != [symbol]:
            raise StNoticeEvidenceError('November 30 investor-relations classification differs')
    for identity in NAME_CHANGES:
        row = prior_view[identity]
        row['codes'][0]['short_name'] = previous[identity]['codes'][0]['short_name']
    for entry in prior_view[BOND_CHANGE]['codes']:
        if entry['stock_code'] == '148525':
            entry['ann_type'] = 'Bond,SZBond'

    # The older review validates the exact reconstructed view and the original
    # precision limit. Neither of the caller's records is modified.
    reviewed = reviewed_on_nov27(previous, prior_view, precision)
    if reviewed is None:
        raise StNoticeEvidenceError('November 30 catalog does not reproduce the prior reviewed view')
    reviewed_ids = (*INVESTOR_ADDITIONS, *NAME_CHANGES, BOND_CHANGE)
    if any(_selectors(current[identity])
           or freq_mod.classify_st_notice_risk_actions(current[identity]['title'])
           for identity in reviewed_ids):
        raise StNoticeEvidenceError('November 30 catalog difference changes an ST action')
    verify_documents()

    added = current.keys() - previous.keys()
    changed = sorted(added | {identity for identity in previous if previous[identity] != current[identity]})
    old_unchanged = previous.keys() - set(NAME_CHANGES)
    original_precision = precision(
        {identity: previous[identity] for identity in old_unchanged},
        {identity: current[identity] for identity in old_unchanged},
    )
    return dict(reviewed, policy='exact_nov26_catalog_reobservation_20261130_v1',
                precision_changed_event_count=original_precision['changed_event_count'],
                maximum_delta_microseconds=original_precision['maximum_delta_microseconds'],
                crossed_integer_second_count=original_precision['crossed_integer_second_count'],
                changed_event_count=len(changed), changed_event_ids_sha256=sha256(canonical(changed)).hexdigest(),
                reviewed_non_st_added_ids=sorted(set(reviewed['reviewed_non_st_added_ids']) | set(INVESTOR_ADDITIONS)),
                reviewed_catalog_name_changes=list(NAME_CHANGES), reviewed_bond_classification=[BOND_CHANGE],
                current_stable_native_sha256=OBSERVED)
