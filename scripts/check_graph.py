#!/usr/bin/env python3
import argparse
import datetime as dt
import json
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', default='http://localhost:8080')
    parser.add_argument('--admin', default='100000')
    parser.add_argument('--output', type=Path, default=Path('results/graph_verification'))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    def call(name, path, params=None, method='GET'):
        url = args.base.rstrip('/') + path
        if params:
            url += '?' + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, method=method, headers={'Person-Id': args.admin})
        deadline = time.monotonic() + 300
        while True:
            try:
                with urllib.request.urlopen(request, timeout=600) as response:
                    result = json.load(response)
                break
            except urllib.error.HTTPError as error:
                # Полная сверка после загрузки demo-data может ещё занимать блокировку.
                if error.code == 409 and path == '/api/graph/sync/reconcile' and time.monotonic() < deadline:
                    error.close()
                    time.sleep(2)
                    continue
                raise RuntimeError(f'{method} {url}: {error.code} {error.read().decode("utf-8")}') from error
        (args.output / (name + '.json')).write_text(
            json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print('OK', name, flush=True)
        return result

    call('reconcile', '/api/graph/sync/reconcile', method='POST')
    assert call('reconcile_check', '/api/graph/sync/reconcile', {'dryRun': 'true'}, 'POST')['consistent']
    schema = call('schema', '/api/graph/schema')
    uid_index = next(index for index in schema['indexes'] if index['name'] == 'byUid')
    assert uid_index['unique'] and uid_index['consistency'] == 'LOCK', uid_index
    assert uid_index['status'] == ['ENABLED'], uid_index
    mixed = next(index for index in schema['indexes'] if index['name'] == 'byText')
    assert mixed['type'] == 'mixed' and mixed['status'] == ['ENABLED'], mixed
    assert set(mixed['keys']) == {'name', 'roomType', 'capacity'}, mixed

    rooms = call('source_rooms', '/api/rooms')
    expected = {'room:' + room['id'] for room in rooms if room['capacity'] >= 100}
    found = call('search_capacity', '/api/graph/search', {'label': 'room', 'minCapacity': 100, 'limit': 500})
    assert expected and {room['uid'] for room in found['items']} == expected, found
    room_type = rooms[0]['type']
    typed = call('search_type', '/api/graph/search', {'label': 'room', 'roomType': room_type, 'limit': 500})
    assert {room['uid'] for room in typed['items']} == {
        'room:' + room['id'] for room in rooms if room['type'] == room_type}, typed
    named = call('search_text', '/api/graph/search', {'text': 'Энтерпрайз', 'label': 'room'})
    assert 'room:K49-1216' in {room['uid'] for room in named['items']}, named
    combined = call('search_combined', '/api/graph/search', {
        'label': 'room', 'roomType': room_type, 'minCapacity': 100, 'limit': 500})
    assert {room['uid'] for room in combined['items']} == {
        'room:' + room['id'] for room in rooms if room['type'] == room_type and room['capacity'] >= 100}

    profiles = call('profile_compare', '/api/graph/profile', {
        'uid': 'room:K49-1216', 'name': 'Энтерпрайз 1216', 'eid': 'contains:K49:K49-1216'})
    for kind, arg in [('text', 'Энтерпрайз'), ('capacity', '100')]:
        profile = call('profile_' + kind, '/api/graph/profile/' + kind, {'arg': arg})
        assert any(index.get('index') == 'byText' for index in profile['indexes']), profile
    assert any(index.get('index') == 'byUid' for index in profiles['uid (byUid)']['indexes']), profiles
    first = call('neighbors_1', '/api/graph/neighbors/person:100000', {'depth': 1})
    second = call('neighbors_2', '/api/graph/neighbors/person:100000', {'depth': 2})
    assert first['levels'][0]['newVertices'] > 0 and len(second['levels']) == 2
    assert second['totalVertices'] > first['totalVertices']
    access = call('access', '/api/graph/access/100000')
    assert access['roomsAllowed'] == len(rooms), access
    components = call('components', '/api/graph/components', {'edges': 'access'})
    assert components['components'] > 0 and components['vertices'] == sum(schema['counts']['vertices'].get(
        label, 0) for label in ('person', 'organization', 'building', 'room')), components
    (args.output / 'metadata.json').write_text(json.dumps({
        'checkedAt': dt.datetime.now(dt.timezone.utc).isoformat(), 'base': args.base,
        'checks': 'reconcile, schema, mixed search vs source, profile, neighbors, access, GraphComputer',
    }, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print('Все проверки графа пройдены', flush=True)


if __name__ == '__main__':
    main()
